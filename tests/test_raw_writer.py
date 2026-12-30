from confluent_kafka import KafkaError, KafkaException

from graph_investigation_agent_for_aml import raw_writer


class Message:
    def topic(self):
        return "aml-transactions"

    def partition(self):
        return 0

    def offset(self):
        return 10


class Partition:
    def __init__(self, error=None):
        self.error = error


class Consumer:
    def __init__(self):
        self.commits = 0
        self.polls = 0

    def commit(self, *, message, asynchronous):
        assert message.offset() == 10
        assert asynchronous is False
        self.commits += 1
        if self.commits == 1:
            raise KafkaException(KafkaError(KafkaError._TIMED_OUT))
        return [Partition("temporary commit failure")] if self.commits == 2 else []

    def poll(self, timeout):
        self.polls += 1
        return object()


def test_commit_retry_keeps_the_pending_message(monkeypatch):
    consumer = Consumer()
    monkeypatch.setattr(raw_writer.time, "sleep", lambda _: None)

    raw_writer.commit_offset(consumer, Message())

    assert consumer.commits == 3
    assert consumer.polls == 0


def test_commit_stops_after_repeated_failure_or_shutdown(monkeypatch):
    class FailedConsumer(Consumer):
        def commit(self, *, message, asynchronous):
            self.commits += 1
            raise KafkaException(KafkaError(KafkaError._TIMED_OUT))

    monkeypatch.setattr(raw_writer.time, "sleep", lambda _: None)
    consumer = FailedConsumer()
    assert raw_writer.commit_offset(consumer, Message()) is False
    assert consumer.commits == 3
    assert raw_writer.commit_offset(consumer, Message(), lambda: False) is False
    assert consumer.commits == 3
