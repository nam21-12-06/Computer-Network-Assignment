"""Bounded, thread-safe event queue for local application consumers."""

from collections import deque, namedtuple
from copy import deepcopy
from threading import RLock


ChatEvent = namedtuple("ChatEvent", "event_id name payload")


class EventCursorExpired(RuntimeError):
    """The consumer missed events which have already left the buffer."""

    def __init__(self, latest_id):
        super(EventCursorExpired, self).__init__("reload history before polling again")
        self.latest_id = latest_id


class EventBus(object):
    """Thread-safe ring buffer publishing incremental chat events."""

    def __init__(self, capacity=512):
        if type(capacity) is not int or capacity < 1:
            raise ValueError("capacity must be a positive integer")
        self._events = deque(maxlen=capacity)
        self._last_id = 0
        self._lock = RLock()

    def publish(self, name, payload):
        """Append an event and return an independent snapshot of it."""
        if not isinstance(name, str) or not name:
            raise ValueError("name must be a nonempty string")
        if not isinstance(payload, dict):
            raise ValueError("payload must be a dictionary")
        payload = deepcopy(payload)
        with self._lock:
            event = ChatEvent(self._last_id + 1, name, payload)
            snapshot = deepcopy(event)
            self._events.append(event)
            self._last_id = event.event_id
            return snapshot

    def poll(self, after_id=0, limit=100):
        """Return at most limit events after the cursor, without consuming them."""
        if type(after_id) is not int or after_id < 0:
            raise ValueError("after_id must be a nonnegative integer")
        if type(limit) is not int or limit < 1:
            raise ValueError("limit must be a positive integer")
        with self._lock:
            if after_id > self._last_id:
                raise ValueError("after_id exceeds the current event ID")
            if self._events and after_id < self._events[0].event_id - 1:
                raise EventCursorExpired(self._last_id)
            events = []
            for event in self._events:
                if event.event_id > after_id:
                    events.append(deepcopy(event))
                    if len(events) == limit:
                        break
            return events, events[-1].event_id if events else after_id
