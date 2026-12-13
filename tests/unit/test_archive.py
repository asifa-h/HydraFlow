import base64
import gzip
import unittest
from unittest.mock import Mock
from lakehouse.archive import persist
from lakehouse.segments import read, write


class ArchiveTests(unittest.TestCase):
    def test_segmenting_and_retries(self):
        rows = [({"topic":"t","partition":i%2,"offset":i,"payload":{"source":"simulator"}},0)
                for i in range(8)]
        client = Mock()
        self.assertEqual(write(client,"b",rows,5000,"gzip",True,3600),2)
        first = [call.kwargs for call in client.put_object.call_args_list]
        self.assertEqual(len(list(read(first[0]["Body"],first[0]["Key"]))),4)
        with self.assertRaises(ValueError):
            list(read(gzip.compress(b"bad"),first[0]["Key"]))
        client.reset_mock()
        write(client,"b",rows,5000,"gzip",True,3600)
        self.assertEqual(first,[call.kwargs for call in client.put_object.call_args_list])
        self.assertGreater(write(client,"b",rows,80,"none",True,3600),2)

    def test_no_commit_until_all_objects_are_durable(self):
        messages = []
        for i in range(2):
            msg = Mock()
            msg.error.return_value = None
            msg.topic.return_value = "test"
            msg.partition.return_value = i
            msg.key.return_value = b"synthetic"
            msg.value.return_value = b"{broken"
            msg.offset.return_value = 17
            msg.timestamp.return_value = (1,0)
            messages.append(msg)
        consumer, client = Mock(), Mock()
        client.put_object.side_effect = [None,OSError("fixture unavailable")]
        with self.assertRaises(OSError):
            persist(consumer,client,messages,set(),1024,"gzip",True,3600)
        consumer.commit.assert_not_called()
        client.put_object.side_effect = None
        consumer.commit.return_value = []
        persist(consumer,client,messages,set(),1024,"gzip",True,3600)
        self.assertEqual([tp.offset for tp in consumer.commit.call_args.kwargs["offsets"]],[18,18])
        obj = client.put_object.call_args.kwargs
        row = next(read(obj["Body"],obj["Key"]))
        self.assertEqual(base64.b64decode(row["raw_base64"]),b"{broken")
