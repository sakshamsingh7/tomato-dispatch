from concurrent.futures import ThreadPoolExecutor
from werkzeug.serving import BaseWSGIServer, WSGIRequestHandler


class PooledWSGIServer(BaseWSGIServer):
    """WSGI server backed by a bounded ThreadPoolExecutor."""

    request_queue_size = 256
    allow_reuse_address = True

    def __init__(self, host, port, app, max_workers: int = 48):
        self._pool = ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix="http-worker")
        super().__init__(host, port, app, handler=WSGIRequestHandler)

    def process_request(self, request, client_address):
        self._pool.submit(self.process_request_thread, request, client_address)

    def process_request_thread(self, request, client_address):
        try:
            self.finish_request(request, client_address)
        except Exception:
            self.handle_error(request, client_address)
        finally:
            self.shutdown_request(request)

    def server_close(self):
        super().server_close()
        self._pool.shutdown(wait=False, cancel_futures=True)
