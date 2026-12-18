#!/bin/bash
# mkproj.sh DIR : create a fresh task project
set -e; d=$1; rm -rf "$d"; mkdir -p "$d/inv" "$d/tests"
cat > "$d/inv/__init__.py" <<'P'
P
cat > "$d/inv/parse.py" <<'P'
from dataclasses import dataclass


@dataclass
class Item:
    name: str
    qty: int
    price: float


def parse_line(line):
    """Parse 'name,qty,price' (spaces around fields allowed) into an Item."""
    name, qty, price = line.split(",")
    return Item(name, qty, float(price))


def parse_file(text):
    """Parse every non-empty line; lines starting with '#' are comments."""
    return [parse_line(l) for l in text.splitlines()]
P
cat > "$d/inv/report.py" <<'P'
def value(item):
    return item.qty + item.price


def total_value(items):
    return sum(value(i) for i in items)


def top_n(items, n):
    """Return the names of the n items with the highest value (qty * price),
    highest first. Ties are broken by name, alphabetically. If n is larger
    than the number of items, return all of them."""
    raise NotImplementedError
P
cat > "$d/tests/__init__.py" <<'P'
P
cat > "$d/tests/test_inv.py" <<'P'
import unittest
from inv.parse import parse_line, parse_file
from inv.report import total_value, top_n


class T(unittest.TestCase):
    def test_parse(self):
        i = parse_line("bolt,10,0.5")
        self.assertEqual((i.name, i.qty, i.price), ("bolt", 10, 0.5))

    def test_total(self):
        items = parse_file("bolt,10,0.5\nnut,4,0.25\n")
        self.assertAlmostEqual(total_value(items), 6.0)

    def test_top(self):
        items = parse_file("a,1,1\nb,5,1\nc,2,1\n")
        self.assertEqual(top_n(items, 2), ["b", "c"])


if __name__ == "__main__":
    unittest.main()
P
