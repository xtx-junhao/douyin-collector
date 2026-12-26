CREATE TABLE authors(id TEXT PRIMARY KEY,rank INTEGER,nickname TEXT,state TEXT DEFAULT 'pending',url TEXT,declared TEXT,profile_json TEXT,end_at TEXT,error TEXT,updated REAL);
CREATE TABLE works(id TEXT PRIMARY KEY,kind TEXT,raw TEXT);
CREATE TABLE members(author TEXT,work TEXT,PRIMARY KEY(author,work));
CREATE TABLE events(at REAL,author TEXT,kind TEXT,amount INTEGER,note TEXT);
CREATE TABLE retry_attempts(author TEXT PRIMARY KEY,attempts INTEGER);
CREATE TABLE works_retries(author TEXT PRIMARY KEY,retry_after REAL,reason TEXT);
CREATE TABLE profile_review_attempts(author TEXT PRIMARY KEY,at REAL);
CREATE TABLE scheduler_policy(key TEXT PRIMARY KEY,value INTEGER,author TEXT,updated REAL);