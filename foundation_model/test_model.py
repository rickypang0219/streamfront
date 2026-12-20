"""Feed the public API an explicit sequence of live and replay messages."""

from statistics import mean, pstdev

import pytest

from .model import (
    Client,
    Err,
    Event,
    Fetch,
    FetchResponse,
    Gap,
    InvalidPageSizeError,
    InvalidSequenceError,
    Ok,
    PagedLog,
    Server,
    Some,
    State,
)


def test_freeze_transformation_but_keep_receiving_live_events() -> None:
    mock_first_event_list = [Event(100, 850), Event(103, 853)]
    mock_req_event = Fetch(101, 102)
    mock_listening_events = [Event(104, 854), Event(105, 855)]
    mock_response_event = FetchResponse(mock_req_event, (Event(101, 851), Event(102, 852)))

    applied: list[Event] = []
    client = Client(applied.append, page_size=2)
    assert (client.state, client.history.last) == (State.INIT, 0)
    assert [client.receive(e) for e in mock_first_event_list] == [
        Ok(None),
        Ok(Some(mock_req_event)),
    ]
    assert client.state is State.FROZEN
    assert client.pending == (Event(103, 853),)

    for event in mock_listening_events:
        assert client.receive(event) == Ok(None)
        assert client.state is State.FROZEN
        assert client.history.last == 100
        assert applied == [Event(100, 850)]
    assert client.pending == (Event(103, 853), *mock_listening_events)

    assert client.on_response(mock_response_event) == Ok(None)
    assert (client.state, client.pending) == (State.LIVE, ())
    assert applied == [Event(n, n + 750) for n in range(100, 106)]
    assert list(client.history) == applied
    assert client.history.get(102) == Event(102, 852)
    assert client.receive(Event(106, 856)) == Ok(None)
    assert client.history.last == 106


@pytest.mark.parametrize("response_after", [103, 104, 105])
def test_response_timing_does_not_change_results(response_after: int) -> None:
    server = Server(page_size=2)
    applied: list[Event] = []
    client = Client(applied.append)
    for seq in range(1, 106):
        event = server.publish(850)
        if seq < 100 or seq in (101, 102):
            continue
        action = client.receive(event)
        assert action == (Ok(Some(Fetch(101, 102))) if seq == 103 else Ok(None))
        if seq == response_after:
            assert client.on_response(server.fetch(Fetch(101, 102))) == Ok(None)
    assert applied == [Event(n, 850) for n in range(100, 106)]


def test_partial_response_freezes_the_whole_requested_range() -> None:
    applied: list[Event] = []
    client = Client(applied.append)
    assert client.receive(Event(100, 850)) == Ok(None)
    assert client.receive(Event(103, 853)) == Ok(Some(Fetch(101, 102)))
    partial = FetchResponse(Fetch(101, 102), (Event(101, 851),))
    assert client.on_response(partial) == Err(Gap(102))
    assert client.receive(Event(104, 854)) == Err(Gap(102))
    assert client.state is State.GAP
    assert applied == [Event(100, 850)]
    assert [e.seqnum for e in client.pending] == [101, 103, 104]


def test_drain_stops_at_second_gap_and_ignores_stale_response() -> None:
    applied: list[Event] = []
    client = Client(applied.append)
    assert client.receive(Event(100, 850)) == Ok(None)
    assert client.receive(Event(103, 850)) == Ok(Some(Fetch(101, 102)))
    assert client.receive(Event(105, 850)) == Ok(None)
    first = FetchResponse(Fetch(101, 102), (Event(101, 850), Event(102, 850)))
    assert client.on_response(first) == Ok(Some(Fetch(104, 104)))
    assert client.on_response(first) == Ok(None)
    assert (client.state, client.history.last) == (State.FROZEN, 103)
    assert client.pending == (Event(105, 850),)
    second = FetchResponse(Fetch(104, 104), (Event(104, 850),))
    assert client.on_response(second) == Ok(None)
    assert client.state is State.LIVE
    assert [e.seqnum for e in applied] == list(range(100, 106))


def test_overlapping_live_and_reversed_replay_apply_once() -> None:
    applied: list[Event] = []
    client = Client(applied.append)
    for seq in (100, 100, 103, 105, 104, 104, 101):
        action = client.receive(Event(seq, 850))
        assert action == (Ok(Some(Fetch(101, 102))) if seq == 103 else Ok(None))
    reply = FetchResponse(Fetch(101, 102), (Event(102, 850), Event(101, 850)))
    assert client.on_response(reply) == Ok(None)
    assert client.on_response(reply) == Ok(None)
    assert client.receive(Event(102, 850)) == Ok(None)
    assert applied == [Event(n, 850) for n in range(100, 106)]


def test_rebuild_rolling_window_before_scoring_the_reconnect_price() -> None:
    prices: list[int] = []
    scores: dict[int, float] = {}
    live_outputs: list[int] = []

    def score(price: int) -> float:
        window = prices[-3:]
        return (price - mean(window)) / pstdev(window)

    def apply(event: Event) -> None:
        if len(prices) >= 3:
            scores[event.seqnum] = score(event.price)
            if client.state is State.LIVE:
                live_outputs.append(event.seqnum)
        prices.append(event.price)

    client = Client(apply)
    for event in [Event(98, 99), Event(99, 101), Event(100, 100)]:
        assert client.receive(event) == Ok(None)
    reconnect = Event(103, 103)
    assert score(reconnect.price) > 3  # Stale window would signal.
    assert client.receive(reconnect) == Ok(Some(Fetch(101, 102)))
    assert client.receive(Event(104, 104)) == Ok(None)
    assert scores == {}
    reply = FetchResponse(Fetch(101, 102), (Event(101, 101), Event(102, 102)))
    assert client.on_response(reply) == Ok(None)
    assert scores[103] == pytest.approx((103 - 101) / pstdev([100, 101, 102]))
    assert scores[103] < 3
    assert prices == [99, 101, 100, 101, 102, 103, 104]
    assert live_outputs == []
    assert client.receive(Event(105, 105)) == Ok(None)
    assert live_outputs == [105]


def test_paged_log_rejects_invalid_size_and_preserves_cursor_on_gap() -> None:
    with pytest.raises(InvalidPageSizeError, match="page_size must be positive"):
        _ = PagedLog(page_size=0)

    history = PagedLog(page_size=1)
    history.append(Event(100, 850))
    with pytest.raises(InvalidSequenceError, match="expected 101, got sequence 103"):
        history.append(Event(103, 853))
    assert history.last == 100
    history.append(Event(101, 851))
    assert history.get(101) == Event(101, 851)
