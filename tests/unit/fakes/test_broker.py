from linksurf.common.models import URL
from linksurf.common.payload import Payload
from tests.fakes.broker import FakeBroker


class TestFakeBroker:
    async def test_records_messages_by_topic_with_priority(self):
        broker = FakeBroker()
        first = Payload(URL("https://example.com/first"))
        second = Payload(URL("https://example.com/second"), priority=2)
        third = Payload(URL("https://example.com/third"), priority=3)

        assert broker.messages.get("topic") is None

        await broker.publish("topic", (first, 1))

        assert broker.messages.get("topic") == [(first, 1)]

        await broker.publish("topic", (second, 2), (third, 3))

        assert broker.messages.get("topic") == [(first, 1), (second, 2), (third, 3)]
