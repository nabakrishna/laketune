from laketune.executor import locks

TEST_TABLE_ID = "00000000-0000-0000-0000-000000000001"


def test_second_writer_is_blocked_while_first_holds_lock():
    with locks.table_lock(TEST_TABLE_ID) as first_acquired:
        assert first_acquired is True
        assert locks.is_locked(TEST_TABLE_ID) is True
        with locks.table_lock(TEST_TABLE_ID) as second_acquired:
            assert second_acquired is False
    assert locks.is_locked(TEST_TABLE_ID) is False


def test_lock_released_after_context_exit_allows_next_writer():
    with locks.table_lock(TEST_TABLE_ID) as acquired:
        assert acquired is True
    with locks.table_lock(TEST_TABLE_ID) as acquired_again:
        assert acquired_again is True
