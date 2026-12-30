import unittest

from vision.adaptive_counting import AdaptiveCounter, TrajectoryFallbackCounter
from vision.counting_config import validate_config
from vision.scene_calibration import propose_from_tracks
from vision.orientation import restore_box


def config(gates=None, **settings):
    return {"gates": gates or [{"id": "center", "type": "line", "points": [[.5, 0], [.5, 1]]}],
            "settings": {"min_observations": 4, "side_confirmations": 2, "margin": .01,
                         "min_displacement": .04, **settings}}


def feed(counter, points, tid=1, start=1):
    events = []
    for frame, p in enumerate(points, start):
        event = counter.update(tid, frame, p, "car", .9)
        if event:
            events.append(event)
    return events


class AdaptiveCountingTests(unittest.TestCase):
    def test_four_directions(self):
        cases = [
            ([[.2,.5],[.3,.5],[.6,.5],[.7,.5]], [[.5,0],[.5,1]], "left_to_right"),
            ([[.8,.5],[.7,.5],[.4,.5],[.3,.5]], [[.5,0],[.5,1]], "right_to_left"),
            ([[.5,.2],[.5,.3],[.5,.6],[.5,.7]], [[0,.5],[1,.5]], "top_to_bottom"),
            ([[.5,.8],[.5,.7],[.5,.4],[.5,.3]], [[0,.5],[1,.5]], "bottom_to_top"),
        ]
        for pts, line, direction in cases:
            with self.subTest(direction=direction):
                events = feed(AdaptiveCounter(config([{"id":"g", "type":"line", "points":line}])), pts)
                self.assertEqual([e["direction"] for e in events], [direction])

    def test_finite_line_and_jitter(self):
        counter = AdaptiveCounter(config([{"id":"g", "type":"line", "points":[[.5,.2],[.5,.4]]}]))
        self.assertEqual(feed(counter, [[.2,.8],[.3,.8],[.6,.8],[.7,.8]]), [])
        counter = AdaptiveCounter(config())
        self.assertEqual(feed(counter, [[.4,.5],[.42,.5],[.499,.5],[.501,.5],[.48,.5]]), [])

    def test_once_across_multiple_gates_and_return(self):
        gates = [{"id":"a","type":"line","points":[[.4,0],[.4,1]]},
                 {"id":"b","type":"line","points":[[.6,0],[.6,1]]}]
        events = feed(AdaptiveCounter(config(gates)), [[.1,.5],[.2,.5],[.45,.5],[.5,.5],
                                                       [.7,.5],[.8,.5],[.3,.5],[.2,.5]])
        self.assertEqual(len(events), 1)

    def test_gap_and_appearance_do_not_count(self):
        counter = AdaptiveCounter(config())
        feed(counter, [[.2,.5],[.3,.5]])
        self.assertEqual(feed(counter, [[.6,.5],[.7,.5],[.8,.5]], start=20), [])
        self.assertEqual(counter.rejected_gaps, 1)
        self.assertEqual(feed(AdaptiveCounter(config()), [[.6,.5],[.7,.5],[.8,.5],[.9,.5]]), [])

    def test_zone_requires_entry_and_exit(self):
        gates = [{"id":"z","type":"zone","points":[[.4,.2],[.6,.2],[.6,.8],[.4,.8]]}]
        pts = [[.2,.5],[.3,.5],[.45,.5],[.55,.5],[.7,.5],[.8,.5]]
        self.assertEqual(len(feed(AdaptiveCounter(config(gates)), pts)), 1)
        self.assertEqual(feed(AdaptiveCounter(config(gates)), pts[2:]), [])

    def test_reassociation_suppresses_duplicate(self):
        counter = AdaptiveCounter(config())
        events = feed(counter, [[.2,.5],[.3,.5],[.6,.5],[.7,.5]])
        # La nouvelle piste reprend près de la position prédite après une image absente.
        events += feed(counter, [[.9,.5],[.8,.5],[.3,.5],[.2,.5]], tid=2, start=6)
        self.assertEqual(len(events), 1)
        self.assertEqual(counter.reassociations, 1)

    def test_calibration_coherent_and_ambiguous(self):
        horizontal = [((.1,.1+i*.05),(.9,.1+i*.05),(.5,.1+i*.05)) for i in range(12)]
        self.assertIsNotNone(propose_from_tracks(horizontal)["config"])
        crossing = horizontal + [((.1+i*.05,.1),(.1+i*.05,.9),(.1+i*.05,.5)) for i in range(12)]
        self.assertIsNone(propose_from_tracks(crossing)["config"])
        self.assertIsNone(propose_from_tracks([])["config"])

    def test_invalid_config(self):
        for bad in ({}, {"gates":[]}, config([{"id":"a","type":"line","points":[[0,0],[0,0]]}])):
            with self.assertRaises(ValueError):
                validate_config(bad)

    def test_rotation_restores_original_coordinates(self):
        box = (.1, .2, .4, .6)
        for degrees in (0, 90, 180, 270):
            x1,y1,x2,y2 = box
            rotated = {0:box, 90:(1-y2,x1,1-y1,x2), 180:(1-x2,1-y2,1-x1,1-y1),
                       270:(y1,1-x2,y2,1-x1)}[degrees]
            for actual, expected in zip(restore_box(rotated, degrees), box):
                self.assertAlmostEqual(actual, expected)

    def test_fallback_counts_confirmed_motion_once_without_a_gate(self):
        counter = TrajectoryFallbackCounter()
        events = feed(counter, [(0.1+i*.012, .5) for i in range(35)])
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]["direction"], "left_to_right")
        self.assertEqual(events[0]["counting_gate_id"], "trajectory_fallback")
        self.assertEqual(counter.config["gates"], [])

    def test_fallback_rejects_jitter_and_disappearance(self):
        counter = TrajectoryFallbackCounter()
        self.assertEqual(feed(counter, [(.5+(i%2)*.008, .5) for i in range(40)]), [])
        self.assertEqual(feed(counter, [(.8, .5)]*10, start=80), [])
        self.assertEqual(counter.rejected_gaps, 1)

    def test_fallback_reassociation_avoids_second_count(self):
        counter = TrajectoryFallbackCounter()
        events = feed(counter, [(.1+i*.01, .5) for i in range(15)])
        events += feed(counter, [(.26+i*.01, .5) for i in range(15)], tid=2, start=17)
        self.assertEqual(len(events), 1)
        self.assertEqual(counter.reassociations, 1)


if __name__ == "__main__":
    unittest.main()
