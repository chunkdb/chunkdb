set pagination off
set width 0
set confirm off
set print thread-events off
set breakpoint pending on

# Load the DLL symbols at main, then catch the CRT call before Windows
# reports a fail-fast exit.
start
break abort
continue
if $_isvoid($_exitcode)
  thread apply all backtrace
  quit 1
end
if $_exitcode != 0
  quit 1
end
quit 0
