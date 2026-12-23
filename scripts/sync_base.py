"""
Base para scripts de sincronização do BEM.

Fornece:
- Lock distribuído no Redis (bem:sync:{source}:lock)
- Checkpoint por run (bem:sync:{source}:done:{data})
- Agrupamento de espécies pelo campo `bem` com ordenação natural
- Pausa configurável entre grupos
- Kill switch por tempo máximo
- Para automaticamente se grupo inteiro falhar ou erro fatal (ex: IP bloqueado)

Uso — subclasse deve definir:
    source_name: str        ex: "bold", "inaturalist"
    env_prefix:  str        ex: "BOLD", "INAT"

    get_species_rows(session, bem_ids) -> list
    sync_species(row, start_time) -> (upserted, deleted, completed)
        completed=False indica kill switch interno — loop para sem marcar done/failed

    is_fatal_error(exc) -> bool   [opcional, default False]
        True para erros que devem parar tudo imediatamente (ex: IP bloqueado)
"""

import os
import time
from contextlib import contextmanager
from datetime import UTC, datetime
from threading import Event, Thread

from redis.exceptions import RedisError
from scripts.sync_matrix import group_name, group_sort_key, select_rows, species_ids, write_matrix

CHECKPOINT_TTL = 60 * 60 * 25  # 25 horas — cobre re-execução no mesmo dia


class SyncRunner:
    source_name: str = ""
    env_prefix: str = ""

    def __init__(self, app):
        self.app = app
        self.max_runtime = int(os.getenv(f"{self.env_prefix}_MAX_RUNTIME_SECONDS", "14100"))
        self.group_pause = int(os.getenv(f"{self.env_prefix}_GROUP_PAUSE_SECONDS", "60"))
        self._lock_key = f"bem:sync:{self.source_name}:lock"
        self._lock_ttl = 60

    # ---------------------------------------------------------------------------
    # Abstract
    # ---------------------------------------------------------------------------

    def get_species_rows(self, session, bem_ids: list) -> list:
        """Retorna lista de rows a sincronizar. Deve incluir .id e .bem."""
        raise NotImplementedError

    def sync_species(self, row, start_time: float) -> tuple[int, int, bool]:
        """Sincroniza uma espécie. Retorna (upserted, deleted, completed).
        completed=False indica que o kill switch disparou internamente."""
        raise NotImplementedError

    def is_fatal_error(self, exc: Exception) -> bool:
        """True para erros que devem interromper o sync imediatamente."""
        return False

    # ---------------------------------------------------------------------------
    # Redis
    # ---------------------------------------------------------------------------

    def _get_redis(self):
        url = os.getenv("REDIS_URL", "").strip()
        if not url:
            return None
        try:
            import redis

            client = redis.from_url(url, decode_responses=True, socket_timeout=3)
            client.ping()
            return client
        except Exception as exc:
            if os.getenv("SYNC_MODE") == "batch":
                raise RuntimeError("Redis indisponível para proteger o lote") from exc
            self._log(f"[AVISO] Redis indisponível — checkpoint desativado: {exc}")
            return None

    @contextmanager
    def _sync_lock(self, r):
        if r is None:
            yield lambda: None
            return

        # Share the owner token only with this runner's renewal thread.
        lock = r.lock(self._lock_key, timeout=self._lock_ttl, thread_local=False, sleep=1)
        if not lock.acquire(blocking_timeout=self._lock_ttl + 1):
            raise RuntimeError(f"Lock Redis ocupado. TTL restante: {r.ttl(self._lock_key)}s")

        stop = Event()
        lost = Event()

        def renew():
            while not stop.wait(self._lock_ttl / 4):
                try:
                    lock.reacquire()
                except RedisError:
                    lost.set()
                    return

        def check_lock():
            if lost.is_set() or not lock.owned():
                raise RuntimeError("Lock Redis perdido durante a sincronização")

        heartbeat = Thread(target=renew, daemon=True)
        try:
            heartbeat.start()
            yield check_lock
        finally:
            stop.set()
            if heartbeat.is_alive():
                heartbeat.join()
            # redis-py compares the token atomically before deleting the key.
            lock.release()
        if lost.is_set():
            raise RuntimeError("Lock Redis perdido durante a sincronização")

    def _invalidate_public_caches(self):
        """Clear the cached public payloads built from observations and species data.

        Runs inside the app context at the end of every sync. CacheService fails silently
        when Redis is down, so this never stops a sync.
        """
        from app.services.species_dashboard_service import SpeciesDashboardService
        from app.services.species_occurrence_points_service import SpeciesOccurrencePointsService

        SpeciesDashboardService.invalidate()
        SpeciesOccurrencePointsService.invalidate()
        self._log("Caches públicos invalidados (painel e pontos de ocorrência)")

    def _done_key(self, run_date):
        return f"bem:sync:{self.source_name}:done:{run_date}"

    def _failed_key(self, run_date):
        return f"bem:sync:{self.source_name}:failed:{run_date}"

    def _is_done(self, r, run_date, species_id):
        if not r:
            return False
        try:
            return bool(r.sismember(self._done_key(run_date), str(species_id)))
        except Exception:
            return False

    def _mark_done(self, r, run_date, species_id):
        if not r:
            return
        try:
            key = self._done_key(run_date)
            r.sadd(key, str(species_id))
            r.expire(key, CHECKPOINT_TTL)
        except Exception:
            pass

    def _mark_failed(self, r, run_date, species_id):
        if not r:
            return
        try:
            key = self._failed_key(run_date)
            r.sadd(key, str(species_id))
            r.expire(key, CHECKPOINT_TTL)
        except Exception:
            pass

    # ---------------------------------------------------------------------------
    # Logging
    # ---------------------------------------------------------------------------

    def _log(self, msg):
        print(msg, flush=True)

    # ---------------------------------------------------------------------------
    # Processing
    # ---------------------------------------------------------------------------

    def _process_group(self, group_name, species_rows, run_date, r, start_time, check_lock) -> int:
        """Processa um grupo sequencialmente. Retorna o número de falhas recuperáveis."""
        from app.extensions import db

        attempted = 0
        failed = 0
        total_upserted = 0
        total_deleted = 0

        for row in species_rows:
            if self._is_done(r, run_date, row.id):
                self._log(f"  [{row.id}] checkpoint — já processado hoje, pulando")
                continue

            if time.time() - start_time > self.max_runtime:
                raise TimeoutError(f"Tempo máximo atingido antes da espécie {row.id}")

            check_lock()
            attempted += 1

            try:
                upserted, deleted, completed = self.sync_species(row, start_time)
            except Exception as exc:
                if self.is_fatal_error(exc):
                    self._log(f"[FATAL] {group_name} species={row.id}: {exc}")
                    self._mark_failed(r, run_date, row.id)
                    raise
                failed += 1
                self._log(f"[ERRO] {group_name} species={row.id}: {exc}")
                self._mark_failed(r, run_date, row.id)
                continue
            finally:
                db.session.remove()

            check_lock()
            if not completed:
                raise TimeoutError(f"Tempo máximo atingido na espécie {row.id}")
            total_upserted += upserted
            total_deleted += deleted
            self._mark_done(r, run_date, row.id)
            self._log(f"[OK] {group_name} species={row.id} upsert={upserted} removidos={deleted}")

        self._log(
            f"Grupo {group_name}: upsert={total_upserted} removidos={total_deleted} "
            f"falhas={failed}/{attempted}"
        )
        return failed

    def run(self):
        from app.extensions import db

        bem_ids = species_ids()
        mode = os.getenv("SYNC_MODE")
        if mode == "plan":
            with self.app.app_context():
                rows = self.get_species_rows(db.session, bem_ids)
                write_matrix(select_rows(rows, bem_ids))
            return

        if mode == "batch" and int(os.environ["SYNC_INDEX"]) > 0:
            time.sleep(self.group_pause)

        start_time = time.time()
        run_date = datetime.now(UTC).strftime("%Y-%m-%d")
        self._log(f"=== Sync {self.source_name} ===")
        self._log(f"limite={self.max_runtime}s | pausa_entre_grupos={self.group_pause}s")

        r = self._get_redis()
        failures = 0
        with self._sync_lock(r) as check_lock:
            with self.app.app_context():
                rows = select_rows(self.get_species_rows(db.session, bem_ids), bem_ids)
                self._log(f"Espécies: {len(rows)}")
                groups = {}
                for row in rows:
                    name = os.getenv("SYNC_LABEL", "manual") if bem_ids else group_name(row)
                    groups.setdefault(name, []).append(row)

                for index, name in enumerate(sorted(groups, key=group_sort_key)):
                    if index:
                        time.sleep(self.group_pause)
                    group = groups[name]
                    self._log(f"=== Grupo {name} ({len(group)} espécies) ===")
                    failed = self._process_group(name, group, run_date, r, start_time, check_lock)
                    failures += failed
                    if failed and failed == len(group):
                        break

                self._invalidate_public_caches()

        self._log(f"Tempo total: {int(time.time() - start_time)}s")
        if failures:
            raise RuntimeError(f"Falha ao sincronizar {failures} espécie(s)")
