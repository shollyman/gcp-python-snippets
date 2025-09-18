# Copyright 2025 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.


"""Functionality for simplifying consumption of incremental query results."""

import datetime
import logging
import time
from google.cloud import bigquery
from pandas import DataFrame

MIN_TIME_INCREMENT = datetime.timedelta(milliseconds=1)

class QueryManager:
  """QueryManager monitors incremental query jobs and fetches results.
  """

  def __init__(self, client: bigquery.Client, job: bigquery.QueryJob) -> None:
    self._client = client
    self._job = job
    self._PROCESSORS = {
        "DEFAULT": self._default_update_processor,
        "INCREMENTAL": self._incremental_update_processor,
    }
    # setup manager state
    self._done = False
    self._results = []
    self._last_replace = datetime.datetime(
        datetime.MINYEAR, 1, 1, tzinfo=datetime.timezone.utc
    )
    self._last_read_to = datetime.datetime(
        datetime.MINYEAR, 1, 1, tzinfo=datetime.timezone.utc
    )
    self._processor = self._PROCESSORS["DEFAULT"]

  def process_update(self):
    """process_update drives monitoring of the job and collecting any results."""
    # refresh job stats and process using current job metadata
    if self._done:
      logging.info("attempting to process job update after completion")
    if not self._done:
      logging.info("refreshing job and processing updates")
      self._job.reload()
      done = self._job.done(reload=False)
      self._processor()
      if done:
        logging.info("source job {} completed".format(self._job.job_id))
        if self._job.error_result is not None:
          logging.error(
              "source job {} failed with error".format(self._job.job_id)
          )
        self._done = True

  def completed(self) -> bool:
    """Signals whether the manager has finished processing a query and collecting results."""
    return self._done

  def results(self) -> list[DataFrame]:
    """return results from the query

    This example returns a list of DataFrame(s) that comprise the query results.
    """
    return self._results

  def _transition_processor(self, processor: str):
    """transition_processor is used to clear state and switch processing modes."""
    if processor not in self._PROCESSORS:
      raise ValueError(f"unknown processor {processor}")
    logging.info(f"transitioning to processor {processor}")
    # abandon results on transition
    self._results = []
    # reset watermarks
    self._last_replace = datetime.datetime(
        datetime.MINYEAR, 1, 1, tzinfo=datetime.timezone.utc
    )
    self._last_read_to = datetime.datetime(
        datetime.MINYEAR, 1, 1, tzinfo=datetime.timezone.utc
    )
    # replace processor function
    self._processor = self._PROCESSORS[processor]

  def _fetch_truncation_results(
      self, destination: str, end: datetime.datetime
  ) -> DataFrame:
    logging.info(f"preparing a truncation read at {end}")
    SCAN_SQL_INSTANT = "SELECT * FROM `{dest}` FOR SYSTEM TIME AS OF @end"
    resolved_sql = SCAN_SQL_INSTANT.format(dest=destination)
    scan_query = self._client.query(
        resolved_sql,
        job_config=bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter("end", "TIMESTAMP", end)
            ],
        ),
    )
    df = scan_query.result().to_dataframe()
    logging.info(
        "truncation read query {} returned {} rows".format(
            scan_query.job_id, len(df)
        )
    )
    return df

  def _fetch_incremental_results(
      self, destination: str, start: datetime.datetime, end: datetime.datetime
  ) -> DataFrame:
    logging.info(f"preparing an incremental read from {start} to {end}")
    SCAN_SQL_INCREMENTAL = """
      SELECT * EXCEPT(_CHANGE_TIMESTAMP, _CHANGE_TYPE)
      FROM APPENDS(TABLE `{dest}`, @start, @end)
    """
    resolved_sql = SCAN_SQL_INCREMENTAL.format(dest=destination)
    scan_query = self._client.query(
        resolved_sql,
        job_config=bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter("start", "TIMESTAMP", start),
                bigquery.ScalarQueryParameter("end", "TIMESTAMP", end),
            ],
        ),
    )
    df = scan_query.result().to_dataframe()
    logging.info(
        "incremental read query {} returned {} rows".format(
            scan_query.job_id, len(df)
        )
    )
    return df

  def _default_update_processor(self) -> None:
    """This function handles default query result processing.

    It collects results when the source query is finished.
    If it detects that the job is producing incremental results before
    completion, it
    will transition processing to an incremental processor.
    """
    job = self._job
    done = job.done(reload=False)
    if done:
      destination = job.destination
      end = job.ended
      if job.destination is not None:
        df = self._fetch_truncation_results(destination, end)
        self._results.append(df)
    if not done:
      incremental_stats = job.incremental_result_stats
      if not incremental_stats:
        logging.info("no incremental result stats present")
      if incremental_stats is not None:
        if (
            incremental_stats.result_set_last_replace_time is not None
            and incremental_stats.result_set_last_modify_time is not None
        ):
          # incremental stats present and complete, switch to incremental processing
          self._transition_processor("INCREMENTAL")

  def _incremental_update_processor(self) -> None:
    """This function handles incremental result processing.

    When the source job is producing incremental result stats, it will manage
    watermarks and
    read results incrementally.  If it detects that incremental statistics are
    no longer being
    maintained by the job it will transition back to default (results on
    completion) processing.

    It also handles the cases where results are invalidated via table
    truncation.
    """
    job = self._job
    destination = job.destination
    done = job.done(reload=False)
    incremental_stats = job.incremental_result_stats
    if not incremental_stats:
      # incremental stats are no longer present, transition back to default processing
      logging.info(
          "no incremental result stats present, stopping incremental processing"
      )
      self._transition_processor("DEFAULT")

      return
    if (
        incremental_stats.result_set_last_replace_time is None
        or incremental_stats.result_set_last_modify_time is None
    ):
      # incremental stats incomplete, switch back to default processing
      logging.info(
          "incremental result stats fields missing, stopping incremental"
          " processing"
      )
      self._transition_processor("DEFAULT")
      return
    current_replace = incremental_stats.result_set_last_replace_time
    current_modify = incremental_stats.result_set_last_modify_time

    if (
        current_modify + MIN_TIME_INCREMENT > self._last_read_to
    ):  # we have data to process
      if current_replace > self._last_replace:
        # truncation event has occured, discard accumulated results and
        # update watermark info.
        self._results = []  # clear current results
        self._last_replace = current_replace
        self._last_read_to = current_replace
      if current_replace == current_modify and len(self._results) == 0:
        # special case for initial truncation read
        end = current_modify
        df = self._fetch_truncation_results(destination, end)
        self._results.append(df)
        # move last read point immediately after the system time read
        self._last_read_to = end + MIN_TIME_INCREMENT
      else:
        # incremental read
        start = self._last_read_to
        end = current_modify + MIN_TIME_INCREMENT
        df = self._fetch_incremental_results(destination, start, end)
        self._results.append(df)
        self._last_read_to = end