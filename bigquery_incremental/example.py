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

import logging
import time
from google.cloud import bigquery
import querymanager


logging.basicConfig(
    format="%(asctime)s %(levelname)-8s %(message)s",
    level=logging.INFO,
    datefmt="%Y-%m-%d %H:%M:%S",
)

POLL_SECONDS = 3
PROJECT = "your-project-id"
LOCATION = "US"

INCREMENTAL_QUERY_TEXT="SELECT ... FROM ...." # TODO: specify a query




def main():
    # create a client
    client = bigquery.Client(project=PROJECT)

    # setup and run incremental source query
    config = bigquery.QueryJobConfig(
        use_query_cache=False,
        write_incremental_results=True,
    )

    source_query = client.query(
        INCREMENTAL_QUERY_TEXT, job_config=config, location=LOCATION
    )
    logging.info(
        "running incremental query: {}:{}.{}".format(
            source_query.project,
            source_query.location,
            source_query.job_id,
        )
    )

    # Setup a query manager to handle the details of consuming results incrementally.
    result_manager = querymanager.QueryManager(client, source_query)

    while not result_manager.completed():
      result_manager.process_update()
      time.sleep(POLL_SECONDS)
    
    # The incremental query has completed. this example simple examines the gathered
    # output(s), which is a list of python dataframes.
    logging.info("result processing completed")
    logging.info(
        "results contain {} dataframes".format(len(result_manager.results()))
    )
    total_rows = 0
    result_df = 0
    for df in result_manager.results():
      logging.info("result dataframe {} has {} rows".format(result_df, len(df)))
      result_df = result_df + 1
      total_rows = total_rows + len(df)
    logging.info("final row count is {} rows".format(total_rows))


if __name__ == "__main__":
  main()
