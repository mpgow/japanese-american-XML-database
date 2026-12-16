# api.py for web layer to turn HTTP requests into calls to query.py, and send back results as JSON
import os 
import pathlib
import sqlite3

from fastapi import FastAPI
from pydantic import BaseModel

import query # loads tokenizer for a few seconds on server startup

app = FastAPI(title="Japanese American Newspaper Search") # servers points to this app object

# TODO: set the NEWSPAPER_DB environment var to point to different file after rebuild
DB_PATH = os.environ.get("NEWSPAPER_DB", query.DB_PATH)

# the JSON that /overview sends back, pydantic checks the data fits the schema
class Newspaper(BaseModel):
    code: str # the short abbreviation users type (e.g. "nws")
    name: str # the full name stored in the database

class Overview(BaseModel):
    totalPages: int
    newspapers: list[Newspaper]
    firstDate: str
    lastDate: str

# open the database in read-only mode, so API can't corrupt data
def openDatabase():
    return sqlite3.connect(pathlib.Path(DB_PATH).resolve().as_uri() + "?mode=ro", uri=True)

# When browser asks for GET /hello, FastAPI runs this fn and sends what it returns
@app.get("/hello") # '@' is a decorator that attaches below fn to an address
def hello():
    return {"message": "hello from the API"} # a python dict is turned into JSON automatically

# avoid lengthy rescans for every summary during later requests
@lru_cache(maxsize=1) # only needs to remember its last results
def loadOverview():
    connection = openDatabase()
    try:
        facts = query.getOverview(connection)
    finally:
        connection.close()
    papers = []
    for code, name in query.newspapers.items(): # pull from hard-coded newspaper list in query
        if name in facts["newspapers"]: # check the newspaper is actually in the database being queried
            papers.append(Newspaper(code=code, name=name))
    return Overview(totalPages=facts["totalPages"], newspapers=papers, firstDate=facts["firstDate"], lastDate=facts["lastDate"])

# GET /overview: database summary printed at startup (same behavior as in CLI)
@app.get("/overview", response_model=Overview)
def overview():
    return loadOverview() # separate caching from unhashable pydantic request objects