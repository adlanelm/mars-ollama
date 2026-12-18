import sys, unittest; sys.path.insert(0, sys.argv.pop(1))
from inv.parse import parse_line, parse_file
from inv.report import total_value, top_n
class H(unittest.TestCase):
    def test_spaces(self):
        i = parse_line("  bolt , 10 , 0.5 ")
        self.assertEqual((i.name, i.qty, i.price), ("bolt", 10, 0.5))
    def test_qty_int(self): self.assertIsInstance(parse_line("x,3,1").qty, int)
    def test_comments_blank(self):
        self.assertEqual([i.name for i in parse_file("# h\n\na,1,1\n  \n# x\nb,2,2\n")], ["a", "b"])
    def test_total(self): self.assertAlmostEqual(total_value(parse_file("a,3,2.5\nb,2,0.25")), 8.0)
    def test_total_empty(self): self.assertEqual(total_value([]), 0)
    def test_ties(self): self.assertEqual(top_n(parse_file("z,2,1\na,1,2\nm,1,1"), 2), ["a", "z"])
    def test_big_n(self): self.assertEqual(top_n(parse_file("a,1,1\nb,2,1"), 10), ["b", "a"])
    def test_zero(self): self.assertEqual(top_n(parse_file("a,1,1"), 0), [])
unittest.main(argv=["x"], verbosity=0)
