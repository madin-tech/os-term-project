# SOC 3010 distributed job runner

**Team number:** 13
**Team leader:** Madina Abdurahimova

| Course component | Declared owner |
|---|---|
| Worker and limits | Sevinch Pardayeva |
| Scheduler and policy, including server concurrency | Nozima Rustamova |
| Durability and recovery | Madina Habibova |
| Protocol and client | Madina Abdurahimova |
| Operations and report, including testing and load | Madina Abdurahimova |

Team 13 job IDs begin with `T13-`. Set `TEAM ?= 13` in the Makefile when it is added.

See [the protocol and ownership table](PROTOCOL.md) for the draft of report sections 1, 2 and 6.

## Build and run

Build on Ubuntu 22.04 or 24.04 with build-essential. From this directory, run make. For an assigned team number, run make TEAM=NUMBER, replacing NUMBER with the real team number. The number is built into the server. Keep using the same working directory and team number across a restart. The worker and client use the ID returned by the server.

On the server machine:

    ip a
    ./server 5000

On the worker machine, use the server's network address in place of 192.168.1.23:

    ip a
    ./worker 192.168.1.23 5000 1

From a machine that can reach the server:

    C=(./client 192.168.1.23 5000)
    id=$("${C[@]}" submit "printf 'hello\n'" 10)
    "${C[@]}" status "$id"
    "${C[@]}" fetch "$id"

The worker executes submitted shell commands as the account running it. Use an isolated course network with trusted participants. The course protocol uses plain TCP and has no authentication. The server listens on all IPv4 interfaces. Worker capacity is 1–128 and a submitted command can contain up to 1,900 bytes, including quoted shell syntax and newlines.

## How the parts fit together

1. **Protocol and client.** Read client.c and then common.c. The client sends one newline-terminated request. The server can read a line across multiple TCP reads. A closed half-written connection never becomes a submission. Hex encoding keeps shell syntax inside a single frame. Fetch reads the announced byte count, including bytes already read alongside the header.
2. **Scheduler.** Read next_job and dispatch in server.c. A worker gets a job only while active is below slots. The effective priority rises one point every two seconds up to 9. The earliest job ID breaks ties, so a waiting job eventually reaches the same effective priority as newly submitted priority-9 jobs and precedes them.
3. **Worker.** Read run_job, kill_task, reap and report in worker.c. The child executes /bin/sh -c and redirects stdout and stderr into the pipe. The parent uses a monotonic deadline, signals the process group, remembers the reason, and waits for the actual process status. Linux subreaper mode lets the worker collect orphaned grandchildren.
4. **Durability.** See `src/jobs.c` for the job table, journal, and restart recovery. A state record is synced before the state is applied. Output is synced and published before the final state goes in the journal. An interrupted running job is queued again during recovery. The job may therefore repeat an external side effect.
5. **Operations and testing.** Run the self-check in a clean Ubuntu environment. Open the worksheet-style row sections in tests/check.sh to connect each assertion to the briefs. To practice the live defense, trace the program that owns each step, remove an assumption in a local branch, and run the affected check after changing it.

Everything that changes the job table runs on one server event loop. Its socket I/O is nonblocking, so a silent client or a slow fetch does not hold up another socket. Local journal and output operations are synchronous. Server and worker shutdown are initiated with SIGTERM.

## Self-check and evidence

From the repository root:

    make test
    TRACE_FILE="$PWD/policy-trace.txt" bash tests/check.sh

The script creates a temporary working directory, uses port 5000 by default, and removes its test data. It includes acceptance rows 1–13 and checks byte-for-byte fetch, priority dispatch, and aging. Use bash tests/check.sh 5001 if port 5000 is in use. Run on an otherwise idle test machine for the global pgrep assertions. B supplies the real dispatch trace for section 3, C writes the recovery section, and whoever diagnoses a real failure supplies the log and fix for section 5. D assembles the final four-page PDF.

## Fair rehearsal

On two laptops or two VMs, show each address using ip a. Start the worker with the server's non-loopback address. Submit a short job, show its DONE status and fetch its output. Then submit a longer job and wait for RUNNING. On the server, use kill -9 on the server PID and stop the worker with SIGTERM if it has not already exited. Restart the server in the same directory and restart the worker. Show the first job still has its output and the longer job returns to QUEUED, runs again, and finishes.

The course submission calls for a repository URL, a ZIP of the same commit, and report.pdf. On Ubuntu, commit `0724bdc` passed acceptance rows 1–13, binary fetch, and the priority-aging check.
