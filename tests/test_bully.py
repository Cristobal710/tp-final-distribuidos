import unittest

from common.election import Bully, FOLLOWER, LEADER


class BullyGroupTest(unittest.TestCase):
    def group(self, count):
        self.now = 0.0
        self.nodes, self.messages, self.transitions, self.alive = {}, [], [], set(range(count))
        names = [f'node_{node}' for node in range(count)]
        test = self

        class Transport:
            def __init__(self, node):
                self.node = node

            def send(self, name, payload):
                test.messages.append((self.node, int(name.split('_')[1]), payload))

            def reply(self, address, payload):
                test.messages.append((self.node, address[0], payload))

        def create(node):
            election = Bully(node, names, Transport(node), clock=lambda: self.now,
                             on_elected=lambda: self.transitions.append(('elected', node)),
                             on_demoted=lambda: self.transitions.append(('demoted', node)))
            self.nodes[node] = election
            election.start()
            return election

        self.create = create
        for node in range(count):
            create(node)
        self.advance(5)

    def advance(self, seconds):
        for _ in range(seconds * 10):
            self.now += 0.1
            for node in sorted(self.alive):
                self.nodes[node].tick()
            while self.messages:
                source, destination, message = self.messages.pop(0)
                if source in self.alive and destination in self.alive:
                    self.nodes[destination].handle(message, (source, 9001))

    def test_configured_groups_elect_highest_and_replace_failed_leader(self):
        for amount in (1, 2, 3, 5):
            with self.subTest(amount=amount):
                self.group(amount)
                self.assertEqual([node for node in self.alive if self.nodes[node].role == LEADER], [amount - 1])
                if amount > 1:
                    self.alive.remove(amount - 1)
                    self.advance(12)
                    self.assertEqual([node for node in self.alive if self.nodes[node].role == LEADER], [amount - 2])
                    self.alive.add(amount - 1)
                    self.create(amount - 1)
                    self.advance(5)
                    self.assertEqual(self.nodes[amount - 2].role, FOLLOWER)
                    self.assertIn(('demoted', amount - 2), self.transitions)
                    self.assertEqual(self.nodes[amount - 1].role, LEADER)


if __name__ == '__main__':
    unittest.main()
