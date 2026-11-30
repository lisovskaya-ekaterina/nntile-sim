import pytest

from nntile_sim.chunks import Chunk
from nntile_sim.core.scheduling.h2d_requests import backward_from_consumers, consumer_order


def test_consumer_order_preserves_compute_index_at_equal_times():
    assert consumer_order([0, 0, 3]) == [(0, 1, 0, None), (0, 1, 1, None), (3, 1, 2, None)]


@pytest.mark.parametrize('reverse,large,expected', [
    (False, False, [('a', 0), ('b', 0)]),
    (True, False, [('b', 0), ('a', 0)]),
    (False, True, [('b', 0), ('a', 0)]),
    (True, True, [('a', 0), ('b', 0)]),
])
def test_backward_preserves_existing_input_order_options(reverse, large, expected):
    a, b, output = ('a', 0), ('b', 0), ('out', 0)
    chunks = {key: Chunk(*key, size, 4) for key, size in [(a, 1), (b, 3), (output, 4)]}
    requests = backward_from_consumers([0], [{a: (True, False), b: (True, True),
                                              output: (False, True)}], chunks, 1,
                                      reverse_loads=reverse, large_first=large)
    assert requests == [(-4, 0, 0, expected[0]),
                        (-chunks[expected[1]].size_bytes, 0, 0, expected[1]),
                        (0, 1, 0, None)]


def test_backward_serializes_repeated_reads_and_prioritizes_requests_at_ties():
    key = ('a', 0)
    requests = backward_from_consumers([0, 1], [{key: (True, False)}] * 2,
                                      {key: Chunk(*key, 1, 4)}, 1)
    assert requests == [(-1, 0, 0, key), (0, 0, 1, key), (0, 1, 0, None), (1, 1, 1, None)]
