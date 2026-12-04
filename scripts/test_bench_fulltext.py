import unittest

import bench_fulltext as bench


class GeneratorTests(unittest.TestCase):
    def test_same_seed_gives_same_documents(self):
        first = list(bench.documents(3, 25))
        self.assertEqual(first, list(bench.documents(3, 25)))
        self.assertNotEqual(first, list(bench.documents(4, 25)))

    def test_offset_continues_the_sequence(self):
        whole = list(bench.documents(3, 10))
        self.assertEqual(whole[5:], list(bench.documents(3, 5, offset=5)))

    def test_shape_and_languages(self):
        docs = list(bench.documents(1, 200))
        for _, title, body, _ in docs:
            self.assertEqual(len(title.split()), bench.TITLE_TOKENS)
            self.assertTrue(180 <= len(body.split()) <= 220)
        visible = sum(v for *_, v in docs) / len(docs)
        self.assertTrue(.03 < visible < .2, visible)
        text = " ".join(t + b for _, t, b, _ in docs)
        self.assertTrue(any(c in text for c in "çãé"))

    def test_vocabulary_is_distinct_and_zipf_shaped(self):
        words, cumulative = bench.vocabulary(1, "pt")
        self.assertEqual(len(set(words)), bench.VOCAB)
        self.assertTrue(cumulative[0] > cumulative[-1] - cumulative[-2])
        self.assertEqual(bench.digest(2, 5), bench.digest(2, 5))


class ArgumentTests(unittest.TestCase):
    def test_defaults(self):
        args = bench.parse_args([])
        self.assertEqual((args.docs, args.batch), (1_000_000, 1_000))

    def test_bounds(self):
        for bad in (["--docs", "999"], ["--docs", str(bench.MAX_DOCS + 1)],
                    ["--batch", "0"], ["--samples", "0"], ["--commit-samples", "10"]):
            with self.subTest(bad), self.assertRaises(SystemExit):
                bench.parse_args(bad)
        self.assertEqual(bench.parse_args(["--docs", "1000"]).docs, 1000)

    def test_p95(self):
        self.assertEqual(bench.p95(list(range(1, 101))), 95)
        self.assertEqual(bench.p95([4]), 4)


if __name__ == "__main__":
    unittest.main()
