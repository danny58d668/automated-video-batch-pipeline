"""Local-only tests: all AWS clients are fakes/mocks; no AWS credentials needed."""

import copy
from decimal import Decimal
import importlib.util
import io
import operator
from pathlib import Path
import unittest
from contextlib import redirect_stdout
from unittest.mock import Mock, patch


spec = importlib.util.spec_from_file_location("cleanup_handler", Path(__file__).parents[1] / "lambda_function.py")
cleanup = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cleanup)
JOB_ID = "a" * 64


def matches_filter(condition, item):
    """Evaluate the scan filter's supported operators against in-memory records."""
    expression = condition.get_expression()
    op, values = expression["operator"], expression["values"]
    if op in {"AND", "OR"}:
        results = [matches_filter(value, item) for value in values]
        return all(results) if op == "AND" else any(results)
    field = values[0].name
    if op == "attribute_not_exists":
        return field not in item
    if field not in item:
        return False
    return {"=": operator.eq, ">": operator.gt, "<=": operator.le}[op](item[field], values[1])


class Table:
    def __init__(self):
        self.job = {"jobId": JOB_ID, "status": "SUCCEEDED", "generation": Decimal(1),
                    "finishedAt": Decimal(1000), "resultExpiresAt": Decimal(8200)}
        self.updates = []
        self.reads = []

    def get_item(self, **args):
        self.reads.append(args)
        return {"Item": copy.deepcopy(self.job)}

    def update_item(self, **args):
        self.updates.append(args)
        for name, field in args["ExpressionAttributeNames"].items():
            if name.startswith("#f"):
                self.job[field] = args["ExpressionAttributeValues"][":v" + name[2:]]
        return {}


class VersionedS3:
    def __init__(self):
        self.objects = [
            (f"inputs/{JOB_ID}/source.mp4", "v1", False),
            (f"inputs/{JOB_ID}/source.mp4", "v2", False),
            (f"inputs/{JOB_ID}/source.mp4", "marker", True),
            (f"outputs/{JOB_ID}/attempt/result.mp4", "out1", False),
            (f"outputs/{JOB_ID}/old-attempt/result.mp4", "out0", False),
            ("Frontend/index.html", "web1", False),
            ("outputs/other-job/attempt/result.mp4", "other", False),
        ]
        self.deleted = []

    def list_object_versions(self, **args):
        matching = [item for item in self.objects if item[0].startswith(args["Prefix"])]
        selected = matching[:args["MaxKeys"]]
        page = {"IsTruncated": len(matching) > len(selected), "Versions": [], "DeleteMarkers": []}
        for key, version, marker in selected:
            page["DeleteMarkers" if marker else "Versions"].append({"Key": key, "VersionId": version})
        return page

    def delete_objects(self, **args):
        batch = args["Delete"]["Objects"]
        assert len(batch) <= 1000
        self.deleted.extend(batch)
        identities = {(item["Key"], item["VersionId"]) for item in batch}
        self.objects = [item for item in self.objects if item[:2] not in identities]
        return {}


class CleanupTests(unittest.TestCase):
    def setUp(self):
        self.table = Table()
        self.s3 = VersionedS3()
        self.cf = Mock()
        self.cf.create_invalidation.return_value = {"Invalidation": {"Id": "INV1", "Status": "InProgress"}}
        self.cf.get_invalidation.return_value = {"Invalidation": {"Id": "INV1", "Status": "Completed"}}
        self.cleaner = cleanup.Cleaner(self.table, self.s3, self.cf, "test-bucket", "DIST1", dry_run=False)
        timer = patch.object(cleanup, "now", return_value=8200)
        timer.start()
        self.addCleanup(timer.stop)
        output = redirect_stdout(io.StringIO())
        output.__enter__()
        self.addCleanup(output.__exit__, None, None, None)

    def test_not_due_or_nonterminal_never_deletes(self):
        for status, expiry in [("SUCCEEDED", 8201), ("PROCESSING", 1), ("QUEUED", 1),
                               ("UPLOADING", 1), ("SUCCEEDED", None),
                               ("SUCCEEDED", 0), ("SUCCEEDED", "1"), ("SUCCEEDED", True)]:
            with self.subTest(status=status, expiry=expiry):
                self.table.job.update(status=status, resultExpiresAt=expiry)
                self.assertEqual("skipped", self.cleaner.clean_job(JOB_ID, None))
        self.assertFalse(self.s3.deleted)
        self.cf.create_invalidation.assert_not_called()

    def test_dry_run_makes_no_writes(self):
        self.cleaner.dry_run = True
        self.assertEqual("previewed", self.cleaner.clean_job(JOB_ID, None))
        self.assertFalse(self.s3.deleted)
        self.assertFalse(self.table.updates)
        self.assertFalse(self.cf.mock_calls)

    def test_deletes_all_versions_and_markers_but_preserves_other_prefixes(self):
        self.assertEqual("pendingInvalidation", self.cleaner.clean_job(JOB_ID, None))
        self.assertEqual(5, len(self.s3.deleted))
        self.assertEqual(2, len(self.s3.objects))
        self.assertEqual({"Frontend/index.html", "outputs/other-job/attempt/result.mp4"},
                         {item[0] for item in self.s3.objects})
        self.assertIn("filesDeletedAt", self.table.job)
        self.assertNotIn("cleanupCompletedAt", self.table.job)
        self.assertEqual("SUCCEEDED", self.table.job["status"])
        args = self.cf.create_invalidation.call_args.kwargs
        self.assertEqual([f"/outputs/{JOB_ID}/*"], args["InvalidationBatch"]["Paths"]["Items"])
        self.assertTrue(self.table.reads[0]["ConsistentRead"])
        self.assertIn("resultExpiresAt = :expiry", self.table.updates[0]["ConditionExpression"])

    def test_completion_waits_for_cloudfront_then_repeated_run_skips(self):
        self.cleaner.clean_job(JOB_ID, None)
        self.cf.get_invalidation.return_value["Invalidation"]["Status"] = "InProgress"
        self.assertEqual("pendingInvalidation", self.cleaner.clean_job(JOB_ID, None))
        self.assertNotIn("cleanupCompletedAt", self.table.job)
        self.cf.get_invalidation.return_value["Invalidation"]["Status"] = "Completed"
        self.assertEqual("completed", self.cleaner.clean_job(JOB_ID, None))
        self.assertEqual("skipped", self.cleaner.clean_job(JOB_ID, None))
        self.cf.create_invalidation.assert_called_once()
        self.assertEqual(5, len(self.s3.deleted))

    def test_partial_delete_error_does_not_mark_files_deleted(self):
        original = self.s3.delete_objects
        self.s3.delete_objects = Mock(return_value={"Errors": [{"Code": "AccessDenied"}]})
        with self.assertRaisesRegex(RuntimeError, "partial deletion"):
            self.cleaner.clean_job(JOB_ID, None)
        self.assertFalse(self.table.updates)
        self.cf.create_invalidation.assert_not_called()
        self.s3.delete_objects = original
        self.assertEqual("pendingInvalidation", self.cleaner.clean_job(JOB_ID, None))

    def test_cloudfront_failure_is_retried_without_redeleting(self):
        self.cf.create_invalidation.side_effect = RuntimeError("temporary failure")
        with self.assertRaises(RuntimeError):
            self.cleaner.clean_job(JOB_ID, None)
        self.assertIn("filesDeletedAt", self.table.job)
        self.assertNotIn("cleanupCompletedAt", self.table.job)
        self.cf.create_invalidation.side_effect = None
        self.cleaner.clean_job(JOB_ID, None)
        self.assertEqual(5, len(self.s3.deleted))

    def test_lost_invalidation_record_reuses_same_caller_reference(self):
        original = self.table.update_item

        def fail_invalidation_record(**args):
            if "cleanupInvalidationId" in args["ExpressionAttributeNames"].values():
                raise RuntimeError("DynamoDB temporarily unavailable")
            return original(**args)

        self.table.update_item = fail_invalidation_record
        with self.assertRaises(RuntimeError):
            self.cleaner.clean_job(JOB_ID, None)
        self.table.update_item = original
        self.cleaner.clean_job(JOB_ID, None)
        requests = [call.kwargs for call in self.cf.create_invalidation.call_args_list]
        self.assertEqual(requests[0], requests[1])

    def test_more_than_1000_versions_are_all_deleted(self):
        self.s3.objects = [(f"outputs/{JOB_ID}/result.mp4", f"v{i}", False) for i in range(1005)]
        self.cleaner.clean_job(JOB_ID, None)
        self.assertEqual(1005, len(self.s3.deleted))
        self.assertFalse(self.s3.objects)

    def test_dry_run_version_listing_paginates(self):
        self.s3 = Mock()
        self.cleaner.s3 = self.s3
        prefix = f"inputs/{JOB_ID}/"
        self.s3.list_object_versions.side_effect = [
            {"Versions": [{"Key": prefix + "source.mp4", "VersionId": "v1"}],
             "IsTruncated": True, "NextKeyMarker": prefix + "source.mp4", "NextVersionIdMarker": "v1"},
            {"DeleteMarkers": [{"Key": prefix + "source.mp4", "VersionId": "marker"}]},
        ]
        self.assertEqual(2, self.cleaner.preview_prefix(prefix, None))
        self.assertEqual("v1", self.s3.list_object_versions.call_args.kwargs["VersionIdMarker"])

    def test_empty_filtered_scan_page_does_not_stop_pagination(self):
        self.table.scan = Mock(side_effect=[
            {"Items": [], "ScannedCount": 50, "LastEvaluatedKey": {"jobId": "previous"}},
            {"Items": [{"jobId": JOB_ID}], "ScannedCount": 1},
        ])
        self.cleaner.dry_run = True
        result = self.cleaner.run({}, None)
        self.assertEqual(51, result["scanned"])
        self.assertEqual(1, result["previewed"])
        self.assertEqual({"jobId": "previous"}, self.table.scan.call_args.kwargs["ExclusiveStartKey"])

    def test_stale_scan_record_is_reread_and_skipped(self):
        self.table.scan = Mock(return_value={"Items": [{"jobId": JOB_ID}]})
        self.table.job["resultExpiresAt"] = Decimal(9999)
        self.assertEqual(1, self.cleaner.run({}, None)["skipped"])
        self.assertFalse(self.s3.deleted)

    def test_single_job_event_does_not_scan(self):
        self.table.scan = Mock(side_effect=AssertionError("Unexpected scan"))
        self.cleaner.run({"jobId": JOB_ID}, None)
        self.table.scan.assert_not_called()

    def test_unsafe_job_ids_and_event_overrides_are_rejected(self):
        for event in [{"jobId": "../Frontend"}, {"jobId": ""}, {"jobId": None},
                      {"force": True}, {"prefix": "Frontend/"}, None]:
            with self.subTest(event=event), self.assertRaises(ValueError):
                self.cleaner.run(event, None)
        self.assertFalse(self.s3.deleted)

    def test_unexpected_s3_prefix_is_rejected(self):
        self.cleaner.s3 = Mock()
        self.cleaner.s3.list_object_versions.return_value = {
            "Versions": [{"Key": "Frontend/index.html", "VersionId": "web"}]}
        with self.assertRaises(ValueError):
            self.cleaner.clean_job(JOB_ID, None)
        self.cleaner.s3.delete_objects.assert_not_called()

    def test_time_budget_defers_unfinished_job_for_next_invocation(self):
        context = Mock()
        context.get_remaining_time_in_millis.return_value = 1000
        result = self.cleaner.run({"jobId": JOB_ID}, context)
        self.assertTrue(result["deferred"])
        self.assertFalse(self.s3.deleted)
        self.assertFalse(self.table.updates)

    def test_one_failed_job_does_not_prevent_other_jobs_then_signals_error(self):
        self.table.scan = Mock(return_value={"Items": [{"jobId": "first"}, {"jobId": "second"}]})
        self.cleaner.clean_job = Mock(side_effect=[RuntimeError("denied"), "completed"])
        with self.assertRaisesRegex(RuntimeError, "1 job"):
            self.cleaner.run({}, None)
        self.assertEqual(2, self.cleaner.clean_job.call_count)

    def use_ttl_mode(self, dry_run=False):
        self.cleaner = cleanup.Cleaner(self.table, self.s3, self.cf, "test-bucket", None,
                                       dry_run=dry_run, cache_mode="ttl", cdn_max_ttl=300)

    def failed_job(self):
        self.table.job.update(status="FAILED", errorCode="VIDEO_TOO_LONG")
        self.table.job.pop("resultExpiresAt")

    def test_existing_failed_job_waits_two_hours_then_cleans_versions_and_metadata(self):
        self.failed_job()
        self.use_ttl_mode()
        with patch.object(cleanup, "now", return_value=8199):
            self.assertEqual("skipped", self.cleaner.clean_job(JOB_ID, None))
        self.assertFalse(self.s3.deleted)
        self.assertEqual("pendingCacheExpiry", self.cleaner.clean_job(JOB_ID, None))
        self.assertEqual(5, len(self.s3.deleted))
        self.assertEqual(2, len(self.s3.objects))
        self.assertEqual(8560, self.table.job["cacheExpiryWaitUntil"])
        self.assertNotIn("cleanupCompletedAt", self.table.job)
        with patch.object(cleanup, "now", return_value=8559):
            self.assertEqual("pendingCacheExpiry", self.cleaner.clean_job(JOB_ID, None))
        with patch.object(cleanup, "now", return_value=8560):
            self.assertEqual("completed", self.cleaner.clean_job(JOB_ID, None))
            self.assertEqual(8560, self.table.job["cleanupCompletedAt"])
            self.assertEqual("skipped", self.cleaner.clean_job(JOB_ID, None))
        self.assertEqual("FAILED", self.table.job["status"])
        self.assertNotIn("resultExpiresAt", self.table.job)
        self.assertEqual(5, len(self.s3.deleted))
        self.cf.create_invalidation.assert_not_called()

    def test_failed_job_with_missing_or_invalid_finish_time_never_deletes(self):
        self.failed_job()
        self.table.job.pop("finishedAt")
        self.assertEqual("skipped", self.cleaner.clean_job(JOB_ID, None))
        # A stale result deadline must not override the failed-job retention rule.
        self.table.job["resultExpiresAt"] = Decimal(1)
        for value in [None, 0, -1, "1000", True, Decimal("NaN"), Decimal("Infinity"),
                      Decimal("1000.5"), Decimal(1001)]:
            with self.subTest(finishedAt=value):
                self.table.job["finishedAt"] = value
                self.assertEqual("skipped", self.cleaner.clean_job(JOB_ID, None))
        self.assertFalse(self.s3.deleted)
        self.assertFalse(self.table.updates)

    def test_failed_job_dry_run_reports_derived_expiry_without_writes(self):
        self.failed_job()
        self.use_ttl_mode(dry_run=True)
        with patch.object(cleanup, "log") as logger:
            self.assertEqual("previewed", self.cleaner.clean_job(JOB_ID, None))
        self.assertEqual(8200, logger.call_args.kwargs["cleanupExpiresAt"])
        self.assertIsNone(logger.call_args.kwargs["resultExpiresAt"])
        self.assertFalse(self.s3.deleted)
        self.assertFalse(self.table.updates)
        self.assertFalse(self.cf.mock_calls)

    def test_failed_job_partial_delete_does_not_start_cache_wait_or_enable_ttl(self):
        self.failed_job()
        self.use_ttl_mode()
        self.s3.delete_objects = Mock(return_value={"Errors": [{"Code": "AccessDenied"}]})
        with self.assertRaisesRegex(RuntimeError, "partial deletion"):
            self.cleaner.clean_job(JOB_ID, None)
        self.assertFalse(self.table.updates)
        self.assertNotIn("cleanupCompletedAt", self.table.job)
        self.assertFalse(self.cf.mock_calls)

    def test_failed_job_supports_invalidation_and_guards_status_finish_and_generation(self):
        self.failed_job()
        self.assertEqual("pendingInvalidation", self.cleaner.clean_job(JOB_ID, None))
        args = self.table.updates[0]
        self.assertEqual("FAILED", args["ExpressionAttributeValues"][":status"])
        self.assertEqual(1000, args["ExpressionAttributeValues"][":expiry"])
        self.assertIn("#status = :status", args["ConditionExpression"])
        self.assertIn("finishedAt = :expiry", args["ConditionExpression"])
        self.assertIn("generation = :generation", args["ConditionExpression"])
        self.assertEqual("completed", self.cleaner.clean_job(JOB_ID, None))
        self.cf.create_invalidation.assert_called_once()
        self.assertNotIn("resultExpiresAt", self.table.job)

    def test_scan_selects_only_expired_successes_and_terminal_failures(self):
        jobs = {
            "success": {"status": "SUCCEEDED", "resultExpiresAt": 8200},
            "failed": {"status": "FAILED", "finishedAt": 1000},
            "new-failure": {"status": "FAILED", "finishedAt": 1001},
            "missing-finish": {"status": "FAILED"},
            "already-cleaned": {"status": "FAILED", "finishedAt": 1000, "cleanupCompletedAt": 8200},
            "new-success": {"status": "SUCCEEDED", "resultExpiresAt": 8201},
        }
        for status in ["UPLOADING", "QUEUED", "PROCESSING"]:
            jobs[status] = {"status": status, "finishedAt": 1, "resultExpiresAt": 1}
        self.table.scan = Mock(side_effect=lambda **args: {
            "ScannedCount": len(jobs),
            "Items": [{"jobId": key} for key, job in jobs.items()
                      if matches_filter(args["FilterExpression"], job)]})
        self.table.get_item = Mock(side_effect=lambda **args: {
            "Item": dict(jobs[args["Key"]["jobId"]], jobId=args["Key"]["jobId"])})
        self.cleaner.dry_run = True
        summary = self.cleaner.run({}, None)
        self.assertEqual(2, summary["previewed"])
        self.assertEqual(0, summary["errors"])
        self.assertEqual({"success", "failed"},
                         {call.kwargs["Key"]["jobId"] for call in self.table.get_item.call_args_list})
        self.assertFalse(self.s3.deleted)
        self.assertFalse(self.table.updates)

    def test_failed_scan_candidate_is_skipped_if_reread_as_queued(self):
        self.failed_job()
        self.table.scan = Mock(return_value={"Items": [{"jobId": JOB_ID}]})
        self.table.job["status"] = "QUEUED"
        self.assertEqual(1, self.cleaner.run({}, None)["skipped"])
        self.assertFalse(self.s3.deleted)
        self.assertFalse(self.table.updates)

    def test_ttl_mode_waits_before_enabling_dynamodb_ttl_and_never_calls_cloudfront(self):
        self.use_ttl_mode()
        result = self.cleaner.run({"jobId": JOB_ID}, None)
        self.assertEqual(1, result["pendingCacheExpiry"])
        self.assertEqual(5, len(self.s3.deleted))
        self.assertEqual(8560, self.table.job["cacheExpiryWaitUntil"])
        self.assertNotIn("cleanupCompletedAt", self.table.job)
        # Simulate the numeric types returned by DynamoDB on a later invocation.
        self.table.job["cacheExpiryStartedAt"] = Decimal(8200)
        self.table.job["cacheExpiryWaitUntil"] = Decimal(8560)
        with patch.object(cleanup, "now", return_value=8559):
            self.assertEqual("pendingCacheExpiry", self.cleaner.clean_job(JOB_ID, None))
            self.assertNotIn("cleanupCompletedAt", self.table.job)
        with patch.object(cleanup, "now", return_value=8560):
            self.assertEqual("completed", self.cleaner.clean_job(JOB_ID, None))
            self.assertEqual(8560, self.table.job["cleanupCompletedAt"])
            self.assertEqual("ttl", self.table.job["cleanupCacheMode"])
            self.assertEqual("skipped", self.cleaner.clean_job(JOB_ID, None))
        self.assertEqual(5, len(self.s3.deleted))
        self.assertFalse(self.cf.mock_calls)

    def test_ttl_mode_starts_new_wait_after_previous_invalidation_failure(self):
        self.cf.create_invalidation.side_effect = RuntimeError("AccessDenied")
        with self.assertRaises(RuntimeError):
            self.cleaner.clean_job(JOB_ID, None)
        self.assertIn("filesDeletedAt", self.table.job)
        self.cf.reset_mock()
        self.use_ttl_mode()
        with patch.object(cleanup, "now", return_value=10000):
            self.assertEqual("pendingCacheExpiry", self.cleaner.clean_job(JOB_ID, None))
        self.assertEqual(10360, self.table.job["cacheExpiryWaitUntil"])
        self.assertNotIn("cleanupCompletedAt", self.table.job)
        self.assertFalse(self.cf.mock_calls)

    def test_ttl_mode_s3_failure_does_not_start_wait_or_complete(self):
        self.use_ttl_mode()
        self.s3.delete_objects = Mock(return_value={"Errors": [{"Code": "AccessDenied"}]})
        with self.assertRaises(RuntimeError):
            self.cleaner.clean_job(JOB_ID, None)
        self.assertNotIn("filesDeletedAt", self.table.job)
        self.assertNotIn("cacheExpiryStartedAt", self.table.job)
        self.assertNotIn("cleanupCompletedAt", self.table.job)
        self.assertFalse(self.cf.mock_calls)

    def test_ttl_mode_dry_run_does_not_start_wait(self):
        self.use_ttl_mode(dry_run=True)
        self.assertEqual("previewed", self.cleaner.clean_job(JOB_ID, None))
        self.assertFalse(self.table.updates)
        self.assertFalse(self.s3.deleted)
        self.assertFalse(self.cf.mock_calls)

    def test_ttl_mode_retries_preserve_or_extend_deadline(self):
        self.use_ttl_mode()
        self.cleaner.clean_job(JOB_ID, None)
        with patch.object(cleanup, "now", return_value=8300):
            self.cleaner.clean_job(JOB_ID, None)
            self.assertEqual(8560, self.table.job["cacheExpiryWaitUntil"])
            self.cleaner.cdn_max_ttl = 600
            self.cleaner.clean_job(JOB_ID, None)
            self.assertEqual(8860, self.table.job["cacheExpiryWaitUntil"])
            self.cleaner.cdn_max_ttl = 300
            self.cleaner.clean_job(JOB_ID, None)
            self.assertEqual(8860, self.table.job["cacheExpiryWaitUntil"])

    def test_invalid_cache_configuration_is_rejected(self):
        for mode, ttl in [("unknown", 300), ("ttl", None), ("ttl", 0), ("ttl", -1),
                          ("ttl", 86401), ("ttl", True), ("ttl", 300.5)]:
            with self.subTest(mode=mode, ttl=ttl), self.assertRaises(ValueError):
                cleanup.Cleaner(self.table, self.s3, self.cf, "bucket", None,
                                cache_mode=mode, cdn_max_ttl=ttl)

    def test_ttl_handler_needs_no_cloudfront_client_or_distribution(self):
        env = {"JOBS_TABLE": "jobs", "MEDIA_BUCKET": "media", "CACHE_CLEANUP_MODE": "ttl",
               "CDN_MAX_TTL_SECONDS": "300", "DRY_RUN": "false"}
        resource = Mock()
        resource.Table.return_value = self.table
        with patch.dict(cleanup.os.environ, env, clear=True), \
                patch.object(cleanup, "_cleaner", None), \
                patch.object(cleanup.boto3, "resource", return_value=resource), \
                patch.object(cleanup.boto3, "client", return_value=self.s3) as clients:
            result = cleanup.lambda_handler({"jobId": JOB_ID}, None)
            self.assertEqual(1, result["pendingCacheExpiry"])
            self.assertEqual(["s3"], [call.args[0] for call in clients.call_args_list])


if __name__ == "__main__":
    unittest.main()
