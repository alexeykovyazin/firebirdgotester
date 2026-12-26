-- Not a part of the original oltp-emul scripts in this folder: the original
-- test creates the two indices of QDISTR in 'oltp_split_heavy_tabs_0.sql',
-- and this tool does not run that script. Without them every operation reads
-- the whole QDISTR table.
create index qdistr_ware_sndop_rcvop on qdistr(ware_id, snd_optype_id, rcv_optype_id);
create descending index qdistr_sndop_rcvop_sndid_desc on qdistr(snd_optype_id, rcv_optype_id, snd_id);

-- PERF_LOG gets a row for every unit, and the units search it by name. The
-- table grows for the whole run, so a full read becomes slower and slower.
create index perf_log_unit on perf_log(unit);
commit;
