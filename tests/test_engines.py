FIRST = [(101, "ASHA", 1200), (102, "RAVI", 1600), (104, "ASHA", 2400)]      # 103 is cancelled


def test_first_run_then_run_again(lab):
    assert lab.run(), lab.task
    assert lab.rows() == FIRST
    assert lab.run() and lab.rows() == FIRST
    assert lab.task["since"].startswith("2026-12-21")
    assert lab.task["rows"] == 1                          # only the last moment was read again


def test_new_changed_and_cancelled_rows(lab):
    lab.run()
    lab.raw["orders"] = [r for r in lab.raw["orders"] if r["order_id"] not in ("102", "104")]
    lab.add("102,2,11,5,PAID,2026-12-22 09:00:00", "104,1,11,3,CANCELLED,2026-12-22 09:30:00", "105,3,10,1,PAID,2026-12-22 10:00:00")
    assert lab.run(), lab.task
    assert lab.rows() == [(101, "ASHA", 1200), (102, "RAVI", 4000), (105, "MEERA", 1200)]


def test_late_customer_is_picked_up_with_lookback(lab):
    lab.add("108,9,10,1,PAID,2026-12-20 23:00:00")
    lab.run(lookback_minutes="1440")
    assert lab.rows() == FIRST                            # the customer isn't there yet
    lab.raw["customers"].append({"customer_id": "9", "customer_name": "Zoya", "city": "Delhi"})
    lab.write_raw()
    assert lab.run(lookback_minutes="1440") and (108, "ZOYA", 1200) in lab.rows()


def test_bad_data_never_reaches_the_target(lab):
    lab.run()
    lab.add("107,1,10,1,PAID,2026-12-23 09:00:00", "107,1,10,9,PAID,2026-12-23 09:00:00")
    assert not lab.run() and lab.rows() == FIRST
    assert lab.task["message"] == "Quality check failed, target not changed: merge_keys_unique"
    lab.raw["orders"].pop()
    lab.write_raw()
    assert lab.run() and (107, "ASHA", 1200) in lab.rows()  # the failed run did not move the start point


def test_append_does_not_repeat_rows(lab):
    kind = dict(load_type="append", merge_keys="", delete_condition="", filter_condition="o.status <> 'CANCELLED'")
    assert lab.run(**kind), lab.task
    assert lab.run(**kind) and lab.task["message"] == "Nothing new" and lab.rows() == FIRST
    lab.add("109,2,10,1,PAID,2026-12-22 09:00:00")
    assert lab.run(**kind) and lab.rows() == FIRST + [(109, "RAVI", 1200)]


def test_totals_with_a_full_load(lab):
    kind = dict(load_type="full", merge_keys="", watermark_column="", delete_condition="", quality_checks="unique:customer; not_null:customer",
                select_columns="c.customer_id AS order_id; c.customer_name AS customer; SUM(o.quantity * p.price) AS amount")
    for _ in range(2):
        assert lab.run(**kind), lab.task
        assert lab.rows() == [(1, "Asha", 3600), (2, "Ravi", 1600), (3, "Meera", 1200)]


def test_a_changed_merge_reads_everything_again(lab):
    lab.run()
    assert lab.run(filter_condition="o.quantity > 0") and lab.task["since"] is None and lab.rows() == FIRST
    assert lab.run(filter_condition="o.quantity > 0") and lab.task["since"]
    assert lab.run(filter_condition="o.quantity > 0", reload=True) and lab.task["since"] is None


def test_a_database_error_keeps_the_data_out_of_the_control_plane(lab):
    lab.run()
    assert not lab.run(select_columns="o.order_id; UPPER(c.customer_name) AS customer; CAST(c.customer_name AS INT) AS amount; o.updated_at")
    assert "Asha" not in str(lab.store.pipelines()) + lab.task["message"] and "data plane's log" in lab.task["message"]
    assert lab.rows() == FIRST


def test_cost_is_counted(lab):
    lab.run()
    assert lab.task["cost"] == round(lab.task["seconds"], 6) and lab.store.costs()[0]["state"] == "no budget"


def test_masks_look_the_same_everywhere(lab):
    lab.raw["customers"][0]["customer_name"] = "4111222233334444"
    lab.raw["customers"][2]["customer_name"] = ""
    lab.write_raw()
    assert lab.run(select_columns="o.order_id; MASK(c.customer_name, 4) AS customer; MASK(c.customer_name) AS amount; o.updated_at", delete_condition=""), lab.task
    rows = lab.rows("SELECT order_id, customer, amount FROM {} ORDER BY 1")
    assert rows[:2] == [(101, "****4444", "****"), (102, "****", "****")]
    assert rows[2][1:] in ((None, None), ("****", "****"))        # an empty text is not a NULL in every engine


def test_merge_latest_keeps_the_newest_row_of_each_key(lab):
    """A source that sends every change as a new row, sometimes twice."""
    lab.add("101,1,10,5,PAID,2026-12-22 09:00:00", "101,1,10,2,PAID,2026-12-21 23:00:00",           # an update, and an older one after it
            "102,2,11,2,CANCELLED,2026-12-22 08:00:00",                                             # cancelled later
            "110,3,10,1,PAID,2026-12-22 10:00:00", "110,3,10,1,PAID,2026-12-22 10:00:00", "110,3,10,9,PAID,2026-12-20 10:00:00")
    assert not lab.run() and "merge_keys_unique" in lab.task["message"]                              # a plain merge stops
    kind = {"load_type": "merge_latest"}
    want = [(101, "ASHA", 6000), (104, "ASHA", 2400), (110, "MEERA", 1200)]
    assert lab.run(**kind), lab.task
    assert lab.rows() == want
    assert lab.run(**kind) and lab.rows() == want
    lab.add("104,1,11,1,PAID,2026-12-23 09:00:00", "104,1,11,2,PAID,2026-12-23 09:30:00")
    assert lab.run(**kind) and lab.rows()[1] == (104, "ASHA", 1600)
    lab.add("111,1,10,1,PAID,2026-12-24 09:00:00", "111,1,10,7,PAID,2026-12-24 09:00:00")            # which one is right?
    assert not lab.run(**kind) and "merge_keys_unique" in lab.task["message"] and len(lab.rows()) == 3


def test_append_is_safe_when_the_report_is_lost(lab):
    """The rows are loaded, then the worker dies before it can report. The next run must not add them again."""
    kind = dict(load_type="append", merge_keys="", delete_condition="", filter_condition="o.status <> 'CANCELLED'")
    count = lambda: len(lab.rows())  # noqa: E731
    assert lab.run(**kind)
    first = count()
    lost = "UPDATE tasks SET status = 'FAILED', watermark = '', rows = 0"
    lab.store.db.execute(lost)
    assert lab.run(**kind) and lab.task["message"] == "Nothing new" and count() == first
    lab.add("120,1,10,1,PAID,2026-12-23 09:00:00")
    assert lab.run(**kind) and count() == first + 1
    lab.store.db.execute(lost)
    lab.add("121,1,10,1,PAID,2026-12-23 10:00:00")
    assert lab.run(**kind) and count() == first + 2
    lab.store.db.execute("DELETE FROM tasks")                    # a new control plane
    assert lab.run(**kind) and count() == first + 2
