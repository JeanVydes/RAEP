"""Independent behavioral assertions against the loopback RAEP agent.
No Rust bindings, generated schemas or test vectors are imported.
"""

from contextlib import closing
import time


def lifecycle(peer, execution, phase, status=None):
    body = peer.event("execution")
    assert body["execution_id"] == execution, body
    observation = body["observation"]
    assert observation["kind"] == "lifecycle", observation
    value = observation["value"]
    assert value["phase"] == phase, value
    if status is not None:
        assert value["outcome"]["status"] == status, value
    return body


def observed(peer, execution, kind):
    body = peer.event(kind)
    assert body["execution"] == execution, body
    return body["value"]


def running(peer, execution):
    lifecycle(peer, execution, "admitted")
    lifecycle(peer, execution, "active")
    call = observed(peer, execution, "tool")["requested"]
    assert call["name"] == "lookup" and call["arguments"] == {"term": "café"}
    assert observed(peer, execution, "tool") == {"started": call["id"]}
    result = observed(peer, execution, "tool")["settled"]
    assert result == {"id": call["id"], "result": {"success": [{"text": "found"}]}}
    opened = observed(peer, execution, "interaction")["opened"]
    assert opened["request"] == {"approval": "Show result?"}
    assert 0 < opened["expires_at_ms"] - time.time_ns() // 1_000_000 <= 60_000
    return opened["id"]


def complete(peer, execution, interaction, invocation):
    payload = {
        "attachment": peer.binding["attachment"],
        "invocation": invocation,
        "interaction": interaction,
        "answer": {"approval": "approve"},
    }
    for _ in range(2):
        reply = peer.request("respond_interaction", payload, "interaction_received")
        assert reply == interaction
    assert observed(peer, execution, "interaction") == {"resolved": interaction}
    message = observed(peer, execution, "message")["opened"]
    added = observed(peer, execution, "message")["part_added"]
    assert added["message"] == message and added["index"] == 0
    prefix = added["part"]["text"]
    delta = observed(peer, execution, "message")["part_delta"]
    assert delta["message"] == message and delta["index"] == 0
    assert delta["offset"] == len(prefix.encode("utf-8"))
    assert prefix + delta["text"] == "café!"
    assert observed(peer, execution, "message") == {"closed": message}


def discovery(peer):
    catalog = peer.request("discover", {}, "discovery")
    assert any(agent["id"] == "demo" for agent in catalog["agents"])
    keys = [operation["id"] for operation in catalog["operations"]]
    for name in ("demo.distance", "example.context.compact"):
        assert {"name": name, "version": "1"} in keys, keys


def submit(peer, invocation, text):
    payload = {
        "attachment": peer.binding["attachment"], "invocation": invocation,
        "message": {"id": "input-" + invocation, "content": [{"text": text}]},
    }
    answer = peer.request("submit", payload, "accepted")
    assert peer.request("submit", payload, "accepted") == answer
    other = dict(payload["message"], content=[{"text": text + "!"}])
    conflict = peer.request("submit", dict(payload, message=other), "rejected")
    assert conflict["code"] == {"standard": "conflict"}, conflict
    return answer["execution"]


def extensions(peer):
    def invoke(invocation, contract, data):
        return peer.request("invoke", {
            "attachment": peer.binding["attachment"],
            "invocation": invocation,
            "resource": {"session": peer.binding["session"]},
            "contract": contract,
            "input": data,
        }, "invoked")

    distance = {"name": "demo.distance", "version": "1"}
    assert invoke("convert", distance, {"metres": 17}) == {"returned": {"centimetres": 1700}}
    counter = {"name": "example.context.compact", "version": "1"}
    execution = invoke("count", counter, {"text": "café"})["started"]
    interaction = running(peer, execution)
    complete(peer, execution, interaction, "approve-count")
    result = observed(peer, execution, "operation_result")
    assert result == {"contract": counter, "output": {"characters": 4}}, result
    lifecycle(peer, execution, "settled", "completed")
    assert invoke("count", counter, {"text": "café"}) == {"started": execution}
    conflict = peer.request("invoke", {
        "attachment": peer.binding["attachment"], "invocation": "count",
        "resource": {"session": peer.binding["session"]},
        "contract": counter, "input": {"text": "changed"},
    }, "rejected")
    assert conflict["code"] == {"standard": "conflict"}, conflict


def exercise(connect, peer_class, url, token):
    with closing(connect(url, token)) as ws:
        peer = peer_class(ws)
        discovery(peer)
        peer.attach({"create": "demo"}, "create")
        assert peer.binding.get("high_water") is None
        session = peer.binding["session"]
        first = submit(peer, "first", "run")
        question = running(peer, first)
        # A second execution can start before the first one settles.
        second = submit(peer, "second", "cancel")
        assert first != second
        other = running(peer, second)
        assert other != question
        complete(peer, first, question, "approve-first")
        lifecycle(peer, first, "settled", "completed")
        extensions(peer)
        result = peer.request("cancel", {
            "attachment": peer.binding["attachment"],
            "invocation": "stop", "execution": second,
        }, "cancellation_requested")
        assert result == second
        lifecycle(peer, second, "cancelling")
        assert observed(peer, second, "interaction") == {"cancelled": other}
        after = peer.position()
        peer.ack()
        # Observe but do not ACK the terminal event. It must remain replayable.
        terminal = lifecycle(peer, second, "settled", "cancelled")
        assert not peer.events
        old_attachment = peer.binding["attachment"]
        assert peer.request("detach", {"attachment": old_attachment}, "detached") == old_attachment

    with closing(connect(url, token)) as ws:
        peer = peer_class(ws, after)
        peer.attach({"existing": session}, "reattach", after)
        assert peer.binding["attachment"] != old_attachment
        assert peer.binding["high_water"] == after["sequence"] + 1
        assert lifecycle(peer, second, "settled", "cancelled") == terminal
        peer.ack()
        stale = peer.request("submit", {
            "attachment": old_attachment, "invocation": "stale",
            "message": {"id": "stale-input", "content": [{"text": "not admitted"}]},
        }, "rejected")
        assert stale["code"] == {"standard": "forbidden"}, stale
        # An ACK is a control message, not an invocation or a completion.
        # Discovery acts as a barrier against extra events or unsolicited replies.
        discovery(peer)
        assert not peer.events
