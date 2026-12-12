import contextlib
import io
import os
import unittest
from datetime import datetime, time
from unittest.mock import patch

import main


class SchedulerConfigurationTests(unittest.TestCase):
    def test_schedule_defaults_match_required_times(self) -> None:
        with patch.dict(os.environ, {}, clear=True):
            self.assertEqual(
                main.configured_schedule_time("UPLOAD_TABLE1_TIME", "08:40"),
                time(8, 40),
            )
            self.assertEqual(
                main.configured_schedule_time("UPLOAD_TABLE2_TIME", "08:45"),
                time(8, 45),
            )

    def test_schedule_time_can_be_configured(self) -> None:
        with patch.dict(os.environ, {"UPLOAD_TABLE1_TIME": "09:15"}):
            self.assertEqual(
                main.configured_schedule_time("UPLOAD_TABLE1_TIME", "08:40").strftime(
                    "%H:%M"
                ),
                "09:15",
            )

    def test_switch_accepts_on_and_off(self) -> None:
        with patch.dict(os.environ, {"UPLOAD_TABLE1_ENABLED": "OFF"}):
            self.assertFalse(main.configured_switch("UPLOAD_TABLE1_ENABLED"))
        with patch.dict(os.environ, {"UPLOAD_TABLE2_ENABLED": "yes"}):
            self.assertTrue(main.configured_switch("UPLOAD_TABLE2_ENABLED"))

    def test_invalid_switch_is_reported(self) -> None:
        with patch.dict(os.environ, {"UPLOAD_TABLE1_ENABLED": "sometimes"}):
            with self.assertRaisesRegex(ValueError, "must be ON or OFF"):
                main.configured_switch("UPLOAD_TABLE1_ENABLED")


class ScheduledUploadTests(unittest.TestCase):
    def test_disabled_table_is_logged_and_not_loaded(self) -> None:
        output = io.StringIO()
        with patch("main.load_data") as load_data, contextlib.redirect_stdout(output):
            main.run_scheduled_upload(1, enabled=False, batch_size=100)

        load_data.assert_not_called()
        self.assertIn("Skipped Table 1 upload", output.getvalue())

    def test_table_two_upload_selects_only_its_csv(self) -> None:
        output = io.StringIO()
        with (
            patch("main.load_data", return_value={"table2": 3}) as load_data,
            contextlib.redirect_stdout(output),
        ):
            main.run_scheduled_upload(2, enabled=True, batch_size=100)

        load_data.assert_called_once_with(100, table_indices=(1,))
        self.assertIn("Uploaded 3 rows to Table 2", output.getvalue())

    def test_table_schedules_trigger_independently(self) -> None:
        with (
            patch("main.datetime") as mocked_datetime,
            patch("main.run_scheduled_upload") as upload,
            patch("main.time.sleep", side_effect=KeyboardInterrupt),
        ):
            mocked_datetime.now.return_value = datetime(2026, 12, 12, 8, 44)
            with self.assertRaises(KeyboardInterrupt):
                main.run_table_schedule(1, time(8, 40), True, 100)
            upload.assert_called_once_with(1, True, 100)

            upload.reset_mock()
            with self.assertRaises(KeyboardInterrupt):
                main.run_table_schedule(2, time(8, 45), True, 100)
            upload.assert_not_called()


if __name__ == "__main__":
    unittest.main()
