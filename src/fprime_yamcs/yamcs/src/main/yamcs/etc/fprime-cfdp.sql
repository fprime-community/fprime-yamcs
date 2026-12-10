-- Streams for the YAMCS CfdpService (loaded through streamConfig.sqlFile).
-- FprimeFilePacketService fills cfdp_in with the CFDP PDUs it finds on APID 3.

create stream cfdp_in (pdu binary)

create stream cfdp_out (gentime TIMESTAMP, entityId long, seqNum int, pdu binary)

-- 1003: TC, APID 3. C000 0000: sequence count and length, patched by FprimeCommandPostprocessor.
-- 0003: FW_PACKET_FILE descriptor.
insert into tc_realtime select gentime, 'cfdp-service' as origin, seqNum, '/yamcs/cfdp/upload' as cmdName, unhex('1003C00000000003') + pdu as binary from cfdp_out
