import unittest
from pyredis.protocol import (
    RESPParser,
    RESPError,
    encode_simple_string,
    encode_error,
    encode_integer,
    encode_bulk_string,
    encode_array,
)


class TestRESPProtocol(unittest.TestCase):

    def test_parser_normal_set_get(self):
        parser = RESPParser()
        # *3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n
        raw = b"*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n"
        parser.feed(raw)
        cmd = parser.get_command()
        self.assertEqual(cmd, ["SET", "key", "value"])
        self.assertIsNone(parser.get_command())

        # GET command: *2\r\n$3\r\nGET\r\n$3\r\nkey\r\n
        raw_get = b"*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n"
        parser.feed(raw_get)
        cmd_get = parser.get_command()
        self.assertEqual(cmd_get, ["GET", "key"])
        self.assertIsNone(parser.get_command())

    def test_parser_fragmented_feed(self):
        parser = RESPParser()
        raw = b"*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n"
        
        # Feed byte by byte
        for byte in raw[:-1]:
            parser.feed(bytes([byte]))
            self.assertIsNone(parser.get_command())

        # Feed last byte
        parser.feed(raw[-1:])
        cmd = parser.get_command()
        self.assertEqual(cmd, ["SET", "key", "value"])
        self.assertIsNone(parser.get_command())

    def test_parser_pipelined_commands(self):
        parser = RESPParser()
        # PING and SET pipelined
        raw = b"*1\r\n$4\r\nPING\r\n*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\nb\r\n"
        parser.feed(raw)

        cmd1 = parser.get_command()
        self.assertEqual(cmd1, ["PING"])

        cmd2 = parser.get_command()
        self.assertEqual(cmd2, ["SET", "a", "b"])

        self.assertIsNone(parser.get_command())

    def test_parser_inline_command(self):
        parser = RESPParser()
        parser.feed(b"PING\r\n")
        cmd = parser.get_command()
        self.assertEqual(cmd, ["PING"])

        parser.feed(b"SET foo bar\n")
        cmd2 = parser.get_command()
        self.assertEqual(cmd2, ["SET", "foo", "bar"])

    def test_parser_errors(self):
        parser = RESPParser()
        # Malformed array length
        parser.feed(b"*abc\r\n")
        with self.assertRaises(RESPError):
            parser.get_command()

        parser2 = RESPParser()
        # Malformed bulk string length
        parser2.feed(b"$xyz\r\n")
        with self.assertRaises(RESPError):
            parser2.get_command()

    def test_serializer_simple_string(self):
        self.assertEqual(encode_simple_string("OK"), b"+OK\r\n")

    def test_serializer_error(self):
        self.assertEqual(encode_error("unknown command"), b"-ERR unknown command\r\n")

    def test_serializer_integer(self):
        self.assertEqual(encode_integer(1000), b":1000\r\n")
        self.assertEqual(encode_integer(-5), b":-5\r\n")

    def test_serializer_bulk_string(self):
        self.assertEqual(encode_bulk_string("hello"), b"$5\r\nhello\r\n")
        self.assertEqual(encode_bulk_string(None), b"$-1\r\n")
        self.assertEqual(encode_bulk_string(b"bytes"), b"$5\r\nbytes\r\n")

    def test_serializer_array(self):
        arr = ["SET", "mykey", "myval", 123, None]
        expected = b"*5\r\n$3\r\nSET\r\n$5\r\nmykey\r\n$5\r\nmyval\r\n:123\r\n$-1\r\n"
        self.assertEqual(encode_array(arr), expected)

    def test_serializer_nested_array(self):
        nested = [["a", "b"], [1, 2]]
        expected = b"*2\r\n*2\r\n$1\r\na\r\n$1\r\nb\r\n*2\r\n:1\r\n:2\r\n"
        self.assertEqual(encode_array(nested), expected)


if __name__ == "__main__":
    unittest.main()
