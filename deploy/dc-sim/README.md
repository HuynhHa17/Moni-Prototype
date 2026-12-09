# dc-sim — Data Center giả lập (DC-01)

Chạy trên VM2 trong `deploy/vm2-workload/compose.yaml` (profile `sim`, dữ liệu mô phỏng). Dựng bằng `./bootstrap.sh --role vm2 --sim` và kích hoạt kịch bản lỗi qua `./demo.sh dc-ups-single` hoặc `./demo.sh dc-blackout` (xem thêm [README.md](../../README.md)).

| Thiết bị | Giao thức | Cổng VM2 | Node DAG |
|---|---|---|---|
| UPS A | SNMP v2c UPS-MIB (RFC 1628) | UDP 1161 | `ups-a` |
| UPS B | SNMP v2c UPS-MIB | UDP 1162 | `ups-b` |
| PDU A | Redfish `PowerEquipment/RackPDUs/1` | TCP 8001 | `pdu-a` |
| PDU B | Redfish | TCP 8002 | `pdu-b` |
| Máy chủ | Redfish `Systems/1` (+ `EthernetInterfaces`, `Processors/GPU0`), `Chassis/1/Power` | TCP 8003 | `dc01-srv01` |
| Cảm biến tủ | SNMP ENTITY-SENSOR-MIB (nhiệt độ, độ ẩm) | UDP 1163 | `rack-01-env` |
| Switch | SNMP IF-MIB (4 cổng) | UDP 1164 | `sw-01` |

- `dcsim/state.py`: mô hình chuỗi nguồn; file `state/state.json` chỉ chứa
  **lệnh** (ai tắt, chạy pin từ lúc nào), số đo được tính theo thời gian thực.
- `dcsim/snmp_pass.py`: helper `pass_persist` cho `snmpd` (mỗi UPS một snmpd).
- `dcsim/redfish.py`: một tiến trình, mỗi thiết bị một cổng.
- `simctl`: CLI trên host; `delay` mô phỏng độ trễ thu thập OOB,
  `--couple-stop/--couple-start` dừng/chạy container workload cùng thời điểm.
- BMC/card mạng của PDU coi như có nguồn standby riêng: khi thiết bị mất điện
  chúng vẫn trả lời và **báo** mất điện (không biến mất).

Kiểm thử: `python -m unittest discover -s src/dcsim/tests -v`.
