"""Run the RAECF laptop coordinator."""

import uvicorn
from dotenv import load_dotenv

load_dotenv()
import config

if __name__ == "__main__":
    uvicorn.run(
        "server.app:app",
        host=config.HOST,
        port=config.PORT,
        reload=False,
    )
