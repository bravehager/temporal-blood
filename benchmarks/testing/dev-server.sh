#!/bin/sh
# Temporal's dev server with the settings that were fastest: timers fire after
# 10 ms and not up to a second late, and garbage is collected less often.
export GOGC=1000
exec "$TEMPORAL_CLI" "$@" \
  --dynamic-config-value system.workflowTimeSkippingEnabled=true \
  --dynamic-config-value 'history.timerProcessorMaxTimeShift="10ms"'
