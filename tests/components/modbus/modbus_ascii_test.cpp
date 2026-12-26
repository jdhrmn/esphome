#include <gtest/gtest.h>

#include <string>
#include <vector>

#include "common.h"
#include "esphome/components/modbus/modbus.h"
#include "esphome/core/hal.h"

namespace esphome::modbus::testing {
namespace {

class AsciiProbeHub : public ModbusClientHub {
 public:
  bool send_frame(const ModbusFrame &frame) { return this->send_frame_(frame); }
  uint32_t tx_offset() const { return this->last_send_tx_offset_; }
  bool waiting() const { return this->waiting_for_response_; }
  std::vector<std::vector<uint8_t>> received;

 protected:
  void process_modbus_server_frame(uint8_t address, std::span<const uint8_t> pdu) override {
    this->received.push_back({address});
    this->received.back().insert(this->received.back().end(), pdu.begin(), pdu.end());
  }
};

void inject_text(InjectableUART &uart, const std::string &text) {
  uart.inject_bytes({reinterpret_cast<const uint8_t *>(text.data()), text.size()});
}

TEST(ModbusAscii, EncodesAndAccountsForWireTime) {
  InjectableUART uart;
  uart.set_baud_rate(9600);
  AsciiProbeHub hub;
  hub.set_uart_parent(&uart);
  hub.set_transmission_mode(ModbusTransmissionMode::TRANSMISSION_MODE_ASCII);
  hub.setup();
  const uint8_t pdu[] = {0x03, 0x00, 0x00, 0x00, 0x01};
  ASSERT_TRUE(hub.send_frame(ModbusFrame(1, pdu, sizeof(pdu))));
  EXPECT_EQ(std::string(uart.written.begin(), uart.written.end()), ":010300000001FB\r\n");
  EXPECT_EQ(hub.tx_offset(), uart.wire_time_us(uart.written.size()) + 1);
}

TEST(ModbusAscii, ReceivesSplitFramesAndResynchronizes) {
  InjectableUART uart;
  AsciiProbeHub hub;
  hub.set_uart_parent(&uart);
  hub.set_transmission_mode(ModbusTransmissionMode::TRANSMISSION_MODE_ASCII);
  hub.setup();
  inject_text(uart, "noise:01030");
  hub.loop();
  EXPECT_TRUE(hub.received.empty());
  inject_text(uart, "2002AD0\r\n:010302002AD1\r\n:0103:010302002AD0\r\n");
  hub.loop();
  const std::vector<uint8_t> expected{1, 3, 2, 0, 0x2A};
  ASSERT_EQ(hub.received.size(), 2u);
  EXPECT_EQ(hub.received[0], expected);
  EXPECT_EQ(hub.received[1], expected);
}

TEST(ModbusAscii, CustomDelimitersAndInvalidCharacters) {
  InjectableUART uart;
  AsciiProbeHub hub;
  hub.set_uart_parent(&uart);
  hub.set_transmission_mode(ModbusTransmissionMode::TRANSMISSION_MODE_ASCII);
  hub.set_ascii_start_of_frame('!', '?');
  hub.setup();
  inject_text(uart, "!0103Z02002AD0\r\n!010302002AD0\r\n");
  hub.loop();
  ASSERT_EQ(hub.received.size(), 1u);
  const uint8_t pdu[] = {0x03, 0x00, 0x00, 0x00, 0x01};
  ASSERT_TRUE(hub.send_frame(ModbusFrame(1, pdu, sizeof(pdu))));
  EXPECT_EQ(std::string(uart.written.begin(), uart.written.end()), "?010300000001FB\r\n");
}

TEST(ModbusAscii, DefaultTimeoutAllowsLongCharacterGaps) {
  InjectableUART uart;
  AsciiProbeHub hub;
  hub.set_uart_parent(&uart);
  hub.set_transmission_mode(ModbusTransmissionMode::TRANSMISSION_MODE_ASCII);
  hub.setup();
  inject_text(uart, ":0103");
  hub.loop();
  delay(800);
  inject_text(uart, "02002AD0\r\n");
  hub.loop();
  ASSERT_EQ(hub.received.size(), 1u);
}

TEST(ModbusAscii, ConfiguredTimeoutDiscardsPartialFrame) {
  InjectableUART uart;
  AsciiProbeHub hub;
  hub.set_uart_parent(&uart);
  hub.set_transmission_mode(ModbusTransmissionMode::TRANSMISSION_MODE_ASCII);
  hub.set_ascii_rx_timeout(100);
  hub.set_turnaround_time(0);
  hub.setup();
  inject_text(uart, ":0103");
  hub.loop();
  delay(150);
  hub.loop();
  EXPECT_FALSE(hub.tx_blocked());
  inject_text(uart, "02002AD0\r\n:010302002AD0\r\n");
  hub.loop();
  ASSERT_EQ(hub.received.size(), 1u);
}

TEST(ModbusAscii, ResponseWatchdogWaitsForPartialFrameUntilCharacterTimeout) {
  InjectableUART uart;
  AsciiProbeHub hub;
  hub.set_uart_parent(&uart);
  hub.set_transmission_mode(ModbusTransmissionMode::TRANSMISSION_MODE_ASCII);
  hub.set_ascii_rx_timeout(500);
  hub.set_send_wait_time(100);
  hub.set_turnaround_time(0);
  hub.setup();
  const uint8_t pdu[] = {0x03, 0x00, 0x00, 0x00, 0x01};
  ASSERT_TRUE(hub.queue_pdu(1, pdu));
  hub.loop();
  ASSERT_TRUE(hub.waiting());
  inject_text(uart, ":0103");
  hub.loop();
  delay(200);
  hub.loop();
  EXPECT_TRUE(hub.waiting());
  delay(400);
  hub.loop();
  EXPECT_FALSE(hub.waiting());
}

}  // namespace
}  // namespace esphome::modbus::testing
