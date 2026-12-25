"""Sits between the database and the stores (see reply.py); a muted store applies half of the requests and answers none."""
import random, time
from concurrent import futures
import grpc
BIG = [("grpc.max_receive_message_length", -1), ("grpc.max_send_message_length", -1)]
muted, lost = [0, 0, 0], {}


class Through(grpc.GenericRpcHandler):
    def __init__(self, n):
        self.n = n; self.ch = grpc.insecure_channel(f"127.0.0.1:{30160 + n}", options=BIG)

    def service(self, details):
        name = details.method.rsplit("/", 1)[1]; call = self.ch.unary_unary(details.method)

        def run(req, ctx):
            if time.time() < muted[self.n] and random.random() < .5: ctx.abort(grpc.StatusCode.UNAVAILABLE, "store unreachable")
            try:
                got = call(req, timeout=60)
            except grpc.RpcError as e:
                ctx.abort(e.code(), e.details())
            if time.time() < muted[self.n]:
                lost[name] = lost.get(name, 0) + 1; ctx.abort(grpc.StatusCode.UNAVAILABLE, "answer lost")
            return got
        return grpc.unary_unary_rpc_method_handler(run)


keep = []
for n in range(3):
    s = grpc.server(futures.ThreadPoolExecutor(96), handlers=[Through(n)], options=BIG); assert s.add_insecure_port(f"127.0.0.1:{20160 + n}"); s.start(); keep.append(s)
