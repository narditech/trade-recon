from dataclasses import replace

from recon.audit import GENESIS, AuditLog


def test_chain_links_entries():
    log = AuditLog()
    a = log.record("x", {"n": 1})
    b = log.record("y", {"n": 2})
    assert a.prev_hash == GENESIS
    assert b.prev_hash == a.hash
    assert (a.seq, b.seq) == (1, 2)
    assert log.verify() == (True, None)


def test_tampering_with_payload_is_detected():
    log = AuditLog()
    log.record("x", {"amount": "100"})
    log.record("y", {"amount": "200"})
    entries = log.store._entries
    entries[0] = replace(entries[0], payload={"amount": "999"})
    assert log.verify() == (False, 1)


def test_deleting_an_entry_is_detected():
    log = AuditLog()
    for i in range(3):
        log.record("x", {"i": i})
    del log.store._entries[1]
    assert log.verify() == (False, 3)


def test_empty_log_verifies():
    assert AuditLog().verify() == (True, None)
