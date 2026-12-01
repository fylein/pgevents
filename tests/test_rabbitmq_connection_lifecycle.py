"""Regression tests for RabbitMQ connection reuse and cleanup."""
import unittest
from unittest import mock

from common.qconnector.rabbitmq_connector import RabbitMQConnector


class RabbitMQConnectionLifecycleTests(unittest.TestCase):
    def setUp(self):
        self.connector = RabbitMQConnector('amqp://guest:guest@localhost/', 'test')

    def test_health_requires_an_open_connection_and_channel(self):
        for connection_open, channel_open in [(True, True), (True, False), (False, True), (False, False)]:
            with self.subTest(connection_open=connection_open, channel_open=channel_open):
                self.connector._RabbitMQConnector__rmq_conn = mock.Mock(is_open=connection_open)
                self.connector._RabbitMQConnector__rmq_channel = mock.Mock(is_open=channel_open)
                self.assertEqual(self.connector.is_connected(), connection_open and channel_open)

    def test_uninitialized_connector_is_disconnected(self):
        self.assertFalse(self.connector.is_connected())
        self.connector._RabbitMQConnector__rmq_conn = mock.Mock(is_open=True)
        self.assertFalse(self.connector.is_connected())

    def test_connect_closes_previous_connection_before_opening_another(self):
        old = mock.Mock(is_open=True)
        self.connector._RabbitMQConnector__rmq_conn = old
        calls = mock.Mock()
        calls.attach_mock(old.close, 'close')
        with mock.patch('common.qconnector.rabbitmq_connector.pika.BlockingConnection') as connect:
            calls.attach_mock(connect, 'connect')
            self.connector.connect()
            self.assertEqual(calls.mock_calls[0], mock.call.close())
            self.assertEqual(calls.mock_calls[1][0], 'connect')
            self.assertIs(self.connector._RabbitMQConnector__rmq_conn, connect.return_value)
            self.assertTrue(self.connector.is_connected())

    def test_disconnect_is_idempotent_for_open_and_closed_connections(self):
        for is_open in (True, False):
            with self.subTest(is_open=is_open):
                old = mock.Mock(is_open=is_open)
                self.connector._RabbitMQConnector__rmq_conn = old
                self.connector._RabbitMQConnector__rmq_channel = mock.Mock(is_open=True)
                self.connector.disconnect()
                self.connector.disconnect()
                self.assertEqual(old.close.call_count, int(is_open))
                self.assertFalse(self.connector.is_connected())

    def test_failed_cleanup_does_not_open_a_replacement(self):
        old = mock.Mock(is_open=True)
        old.close.side_effect = RuntimeError('close failed')
        self.connector._RabbitMQConnector__rmq_conn = old
        with mock.patch('common.qconnector.rabbitmq_connector.pika.BlockingConnection') as connect:
            with self.assertRaisesRegex(RuntimeError, 'close failed'):
                self.connector.connect()
            connect.assert_not_called()
            self.assertIs(self.connector._RabbitMQConnector__rmq_conn, old)
