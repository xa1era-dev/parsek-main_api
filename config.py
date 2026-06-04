import os

REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))

ORCHESTRATOR_HOST = os.getenv("ORCHESTRATOR_HOST", "localhost")
ORCHESTRATOR_PORT = int(os.getenv("ORCHESTRATOR_PORT", "8080"))

ARTIFACTS_PATH = os.getenv("ARTIFACTS_PATH", "artifacts")
PARSERS_PATH = os.getenv("PARSERS_PATH", "parsers")
PIPELINES_PATH = os.getenv("PIPELINES_PATH", "pipelines")

HTTP_HOST = os.getenv("HTTP_HOST", "0.0.0.0")
HTTP_PORT = int(os.getenv("HTTP_PORT", "8060"))
