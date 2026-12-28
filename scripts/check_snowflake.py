"""Check that the service user can sign in to Snowflake."""
import os

import snowflake.connector
from dotenv import load_dotenv

load_dotenv()
con = snowflake.connector.connect(
    account=os.environ["SNOWFLAKE_ACCOUNT"],
    user=os.environ["SNOWFLAKE_USER"],
    private_key_file=os.environ["SNOWFLAKE_PRIVATE_KEY_FILE"],
    role="CAPSTONE_LOADER",
    warehouse="LEARN_WH",
    database="CAPSTONE",
    schema="RAW",
)
print(con.cursor().execute("SELECT CURRENT_USER(), CURRENT_ROLE(), CURRENT_WAREHOUSE()").fetchone())
con.close()