#!/usr/bin/env python3


# test no nemesis:
#   /mnt/c/maelstrom/maelstrom test --workload broadcast --bin ./run.sh --node-count 5 --time-limit 20 --rate 10
#
# test with partition nemesis:
#   /mnt/c/maelstrom/maelstrom test --workload broadcast --bin ./run.sh --node-count 5 --time-limit 20 --rate 10 --nemesis partition
#



import sys
import json
import threading
import time
from queue import Queue, Empty
from dataclasses import dataclass, field
from typing import Any


@dataclass(init=False)
class Event:
    kind: str

@dataclass(init=False)
class PlDeliver(Event):
    src:  str
    body: dict
    kind: str = "PL_DELIVER"

    def __init__(self, src: str, body: dict):
        self.src  = src
        self.body = body
        self.kind = "PL_DELIVER"

@dataclass(init=False)
class BebDeliver(Event):
    src:     str
    payload: Any
    kind:    str = "BEB_DELIVER"

    def __init__(self, src: str, payload: Any):
        self.src     = src
        self.payload = payload
        self.kind    = "BEB_DELIVER"

@dataclass(init=False)
class RbBroadcast(Event):
    value: Any
    kind:  str = "RB_BROADCAST"

    def __init__(self, value: Any):
        self.value = value
        self.kind  = "RB_BROADCAST"


@dataclass(init=False)
class RbDeliver(Event):
    src:   str
    value: Any
    kind:  str = "RB_DELIVER"

    def __init__(self, src: str, value: Any):
        self.src   = src
        self.value = value
        self.kind  = "RB_DELIVER"


@dataclass(init=False)
class Timeout(Event):
    kind: str = "TIMEOUT"

    def __init__(self):
        self.kind = "TIMEOUT"



@dataclass(init=False)
class PfdCrash(Event):
    process: str
    kind:    str = "PFD_CRASH"

    def __init__(self, process: str):
        self.process = process
        self.kind    = "PFD_CRASH"


@dataclass(init=False)
class AppInitReq(Event):
    src:      str
    msg_id:   int
    node_id:  str
    node_ids: list
    kind:     str = "APP_INIT_REQ"

    def __init__(self, src: str, msg_id: int, node_id: str, node_ids: list):
        self.src      = src
        self.msg_id   = msg_id
        self.node_id  = node_id
        self.node_ids = node_ids
        self.kind     = "APP_INIT_REQ"



@dataclass(init=False)
class AppTopologyReq(Event):
    src:      str
    msg_id:   int
    topology: dict
    kind:     str = "APP_TOPOLOGY_REQ"

    def __init__(self, src: str, msg_id: int, topology: dict):
        self.src      = src
        self.msg_id   = msg_id
        self.topology = topology
        self.kind     = "APP_TOPOLOGY_REQ"



@dataclass(init=False)
class AppBroadcastReq(Event):
    src:    str
    msg_id: int
    value:  Any
    kind:   str = "APP_BROADCAST_REQ"

    def __init__(self, src: str, msg_id: int, value: Any):
        self.src    = src
        self.msg_id = msg_id
        self.value  = value
        self.kind   = "APP_BROADCAST_REQ"



@dataclass(init=False)
class AppReadReq(Event):
    src:    str
    msg_id: int
    kind:   str = "APP_READ_REQ"

    def __init__(self, src: str, msg_id: int):
        self.src    = src
        self.msg_id = msg_id
        self.kind   = "APP_READ_REQ"


class NodeState:
    def __init__(self):
        self.node_id:           str   = ""
        self.heartbeat_timeout: float = 5.0
        self._msg_id:           int   = 0
        self.peers:             list  = []
        self.correct:           set   = set()
        self.from_msgs:         dict  = {}
        self.delivered_values:  set   = set()
        self.last_heartbeat:    dict  = {}

    def next_msg_id(self) -> int:
        self._msg_id += 1
        return self._msg_id

_stdout_lock = threading.Lock()


def pl_send(dest: str, body: dict, state: NodeState) -> None:
    msg  = {"src": state.node_id, "dest": dest, "body": body}
    line = json.dumps(msg)
    with _stdout_lock:
        sys.stdout.write(line + "\n")
        sys.stdout.flush()


def beb_broadcast(payload: Any, state: NodeState) -> None:
    """pl-send payload to every process including self."""
    body = {
        "type":    "beb_broadcast",
        "msg_id":  state.next_msg_id(),
        "payload": payload,
    }
    for dest in [state.node_id] + state.peers:
        pl_send(dest, body, state)


def pfd_send_heartbeats(state: NodeState) -> None:
    body = {"type": "heartbeat", "msg_id": state.next_msg_id()}
    for peer in state.peers:
        pl_send(peer, body, state)


def pfd_check_crashes(state: NodeState, event_queue: Queue) -> None:
    now = time.monotonic()
    for peer in list(state.correct):
        last = state.last_heartbeat.get(peer)
        if last is None or (now - last) > state.heartbeat_timeout:
            event_queue.put(PfdCrash(process=peer))


def rb_broadcast(value: Any, state: NodeState) -> None:
    """
    upon event <rb, Broadcast | m> do
        trigger <beb, Broadcast | [DATA, self, m]>
    """
    beb_broadcast({"tag": "DATA", "s": state.node_id, "m": value}, state)


def rb_handle_beb_deliver(src: str, payload: Any,
                          state: NodeState, event_queue: Queue) -> None:
    """
    upon event <beb, Deliver | p, [DATA, s, m]> do
        if m not in from[s] then
            trigger <rb, Deliver | s, m>
            from[s] := from[s] U {m}
            if s not in correct then
                trigger <beb, Broadcast | [DATA, s, m]>
    """
    if not isinstance(payload, dict) or payload.get("tag") != "DATA":
        return

    s = payload["s"]
    m = payload["m"]

    if s not in state.from_msgs:
        state.from_msgs[s] = set()

    if m not in state.from_msgs[s]:
        event_queue.put(RbDeliver(src=s, value=m))
        state.from_msgs[s].add(m)

        if s not in state.correct:
            beb_broadcast({"tag": "DATA", "s": s, "m": m}, state)


def rb_handle_pfd_crash(p: str, state: NodeState) -> None:
    """
    upon event <P, Crash | p> do
        correct := correct \ {p}
        forall m in from[p] do
            trigger <beb, Broadcast | [DATA, p, m]>
    """
    state.correct.discard(p)
    for m in list(state.from_msgs.get(p, set())):
        beb_broadcast({"tag": "DATA", "s": p, "m": m}, state)

def app_reply(dest: str, in_reply_to: int, extra: dict, state: NodeState) -> None:
    body = {"msg_id": state.next_msg_id(), "in_reply_to": in_reply_to, **extra}
    pl_send(dest, body, state)


def process_event(event: Event, state: NodeState, event_queue: Queue) -> None:
    if isinstance(event, AppInitReq):
        # <rb, Init>
        state.node_id  = event.node_id
        state.peers    = [n for n in event.node_ids if n != event.node_id]
        state.correct  = set(event.node_ids)       # correct := PI
        state.from_msgs = {p: set() for p in event.node_ids}  # from[p] := empty

        now = time.monotonic()
        for p in state.peers:
            state.last_heartbeat[p] = now

        app_reply(event.src, event.msg_id, {"type": "init_ok"}, state)

    elif isinstance(event, AppTopologyReq):
        app_reply(event.src, event.msg_id, {"type": "topology_ok"}, state)

    elif isinstance(event, AppBroadcastReq):
        # APP triggers rb-broadcast
        rb_broadcast(event.value, state)
        app_reply(event.src, event.msg_id, {"type": "broadcast_ok"}, state)

    elif isinstance(event, AppReadReq):
        app_reply(event.src, event.msg_id,
                  {"type": "read_ok", "messages": list(state.delivered_values)},
                  state)

    elif isinstance(event, RbBroadcast):
        rb_broadcast(event.value, state)

    elif isinstance(event, RbDeliver):
        state.delivered_values.add(event.value)

    elif isinstance(event, BebDeliver):
        rb_handle_beb_deliver(event.src, event.payload, state, event_queue)

    elif isinstance(event, PlDeliver):
        _route_pl_deliver(event, state, event_queue)

    elif isinstance(event, Timeout):
        pfd_send_heartbeats(state)
        pfd_check_crashes(state, event_queue)

    elif isinstance(event, PfdCrash):
        if event.process in state.correct:  
            rb_handle_pfd_crash(event.process, state)


def _route_pl_deliver(event: PlDeliver, state: NodeState, event_queue: Queue) -> None:
    """
    Demux an incoming PL message by type and enqueue the appropriate
    higher-level event (events are nestable).
    """
    body     = event.body
    msg_type = body.get("type", "")

    if msg_type == "init":
        event_queue.put(AppInitReq(
            src      = event.src,
            msg_id   = body.get("msg_id", 0),
            node_id  = body["node_id"],
            node_ids = body["node_ids"],
        ))

    elif msg_type == "topology":
        event_queue.put(AppTopologyReq(
            src      = event.src,
            msg_id   = body.get("msg_id", 0),
            topology = body.get("topology", {}),
        ))

    elif msg_type == "broadcast":
        event_queue.put(AppBroadcastReq(
            src    = event.src,
            msg_id = body.get("msg_id", 0),
            value  = body["message"],
        ))

    elif msg_type == "read":
        event_queue.put(AppReadReq(
            src    = event.src,
            msg_id = body.get("msg_id", 0),
        ))

    elif msg_type == "beb_broadcast":
        event_queue.put(BebDeliver(
            src     = event.src,
            payload = body.get("payload"),
        ))

    elif msg_type == "heartbeat":
        state.last_heartbeat[event.src] = time.monotonic()



def stdin_reader_thread(event_queue: Queue) -> None:
    """Read STDIN line by line, parse JSON, enqueue PlDeliver. Never touches state."""
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            msg = json.loads(line)
            event_queue.put(PlDeliver(src=msg["src"], body=msg["body"]))
        except (json.JSONDecodeError, KeyError):
            pass


def timer_thread(event_queue: Queue, interval: float) -> None:
    """Enqueue a Timeout event every `interval` seconds."""
    while True:
        time.sleep(interval)
        event_queue.put(Timeout())


def event_processor_thread(event_queue: Queue, state: NodeState) -> None:
    """Dequeue and process events one-by-one. THE ONLY thread that mutates state."""
    while True:
        try:
            event = event_queue.get(timeout=1.0)
        except Empty:
            continue
        try:
            process_event(event, state, event_queue)
        except Exception as exc:
            sys.stderr.write(f"[ERROR] {event}: {exc}\n")
            sys.stderr.flush()

def main() -> None:
    event_queue: Queue = Queue()
    state = NodeState()

    t_stdin = threading.Thread(target=stdin_reader_thread,
                               args=(event_queue,), daemon=True)
    t_timer = threading.Thread(target=timer_thread,
                               args=(event_queue, 1.0), daemon=True)
    t_proc  = threading.Thread(target=event_processor_thread,
                               args=(event_queue, state), daemon=True)

    t_stdin.start()
    t_timer.start()
    t_proc.start()

    t_stdin.join() 


if __name__ == "__main__":
    main()