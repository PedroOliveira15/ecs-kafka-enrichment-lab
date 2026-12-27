"""Check the plot against synthetic trial data, including overlapping send and ACK measurements."""

import unittest
import xml.etree.ElementTree as ET

from check_rollout import BASELINE, COUNT, MODES
from plot_rollout import render
from test_rollout import trial


class RolloutChartTest(unittest.TestCase):
    def setUp(self):
        self.doc = dict(schema=1, baseline=BASELINE, runs=[trial(mode) for mode in MODES])

    def test_three_trials_are_required_and_reverified_before_drawing(self):
        self.doc["runs"].pop()
        with self.assertRaises(ValueError):
            render(self.doc)
        self.doc["runs"].append(trial("canary"))
        self.doc["runs"][2]["traffic"]["counter"] -= 1
        with self.assertRaises(ValueError):
            render(self.doc)

    def test_static_accessible_svg_contains_every_scheduled_reading(self):
        svg = render(self.doc)
        tree = ET.fromstring(svg)
        self.assertEqual(tree.attrib["role"], "img")
        self.assertEqual(tree.attrib["aria-labelledby"], "title description")
        self.assertIsNotNone(tree.find("{*}title"))
        self.assertIsNotNone(tree.find("{*}desc"))
        self.assertEqual(len(tree.findall(".//{*}g[@fill-opacity]/{*}circle")), 3 * COUNT)
        self.assertNotIn("<script", svg)
        self.assertNotIn("href=", svg)
        self.assertEqual(svg, render(self.doc))

    def test_peak_uses_send_time_but_recovery_starts_at_the_ack_gate(self):
        svg = render(self.doc)
        self.assertIn("Peak 7.000 s", svg)
        self.assertIn("Rollback triggered at 25.020 s", svg)
        # The flag is disabled 50 ms after the trigger. Drain from that cut is 1.940 s.
        self.assertIn("+1.990 s", svg)
        self.assertIn("+250.0 ms", svg)
        self.assertIn("+4.050 s", svg)
