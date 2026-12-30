import os

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
SQLALCHEMY_DATABASE_URI = "postgresql+psycopg2://smarttraffic:smarttraffic@postgres:5432/superset"
WTF_CSRF_ENABLED = True
ROW_LIMIT = 10000
