EXTENSION = async_client
MODULES =
DATA = $(wildcard async_client--*.sql)

PG_CONFIG = pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)
