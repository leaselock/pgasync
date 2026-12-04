# PGXN / PGXS entry point: builds and installs both extensions in
# dist/extension (the server library and the client library).
#   make install            # PG_CONFIG=/path/to/pg_config if needed
PG_CONFIG ?= pg_config
EXT_DIRS = dist/extension/server dist/extension/client

all install uninstall installcheck clean:
	@for d in $(EXT_DIRS); do $(MAKE) -C $$d $@ PG_CONFIG=$(PG_CONFIG) || exit 1; done

.PHONY: all install uninstall installcheck clean
