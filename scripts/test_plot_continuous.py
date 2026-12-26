"""Presentation checks share the verifier's small, fully synthetic control and crash fixture."""
import copy
import unittest
import xml.etree.ElementTree as ET

from plot_continuous import lag_series, line_path, render
from test_check_continuous import sample


class ContinuousChartTest(unittest.TestCase):
    def test_missing_position_interrupts_the_path(self):
        samples = [(0, [7, 9], [6, 5]), (500_000, [8, 9], [5, None]), (1_000_000, [9, 9], [5, 9])]
        points = list(lag_series(samples, (0, 1)))
        self.assertEqual(points, [(0.0, 4), (0.5, None), (1.0, 4)])
        self.assertEqual(line_path(points, float, float), "M0.0 4.0 M1.0 4.0")

    def test_lines_do_not_bridge_a_missing_time_slot(self):
        path = line_path([(0.01, 12), (0.52, 14), (1.53, 19)], float, float)
        self.assertEqual(path, "M0.0 12.0 L0.5 14.0 M1.5 19.0")

    def test_only_verified_pairs_can_be_rendered(self):
        source = {"schema": 1, "runs": list(sample())}
        svg = render(source, 1)
        tree = ET.fromstring(svg)
        self.assertEqual(tree.attrib["role"], "img")
        self.assertIn("Pair 1", svg)
        self.assertNotIn("Pair 2", svg)
        self.assertNotIn("<script", svg)
        broken = copy.deepcopy(source)
        broken["runs"][-1]["effects"] = "1" * 720
        with self.assertRaises(ValueError):
            render(broken, 1)
