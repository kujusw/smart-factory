#!/usr/bin/env python3
"""
MQTT 消息处理服务
监听 EMQX Broker 的设备消息，解析后发送到 Kafka
"""

import json
import logging
import os
import sys
import time
from datetime import datetime
from typing import Dict, Any, Optional

import paho.mqtt.client as mqtt
from kafka import KafkaProducer
from kafka.errors import KafkaError

# 添加项目根目录到 Python 路径
project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.append(project_root)

# 加载环境变量
from dotenv import load_dotenv
env_path = os.path.join(project_root, '.env')
load_dotenv(env_path)

# 配置日志
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

class MQTTHandler:
    """MQTT 消息处理器"""
    
    def __init__(self, config: Dict[str, Any]):
        self.config = config
        self.mqtt_client = None
        self.kafka_producer = None
        self.setup_mqtt_client()
        self.setup_kafka_producer()
    
    def setup_mqtt_client(self):
        """设置 MQTT 客户端"""
        self.mqtt_client = mqtt.Client()
        
        # 设置回调函数
        self.mqtt_client.on_connect = self.on_connect
        self.mqtt_client.on_message = self.on_message
        self.mqtt_client.on_disconnect = self.on_disconnect
        self.mqtt_client.on_log = self.on_log
        
        # 设置认证信息（如果需要）
        if self.config.get('MQTT_USERNAME') and self.config.get('MQTT_PASSWORD'):
            self.mqtt_client.username_pw_set(
                self.config['MQTT_USERNAME'],
                self.config['MQTT_PASSWORD']
            )
    
    def setup_kafka_producer(self):
        """设置 Kafka 生产者"""
        try:
            self.kafka_producer = KafkaProducer(
                bootstrap_servers=self.config['KAFKA_BOOTSTRAP_SERVERS'].split(','),
                value_serializer=lambda x: json.dumps(x, ensure_ascii=False).encode('utf-8'),
                key_serializer=lambda x: x.encode('utf-8') if x else None,
                acks='all',
                retries=3,
                retry_backoff_ms=100
            )
            logger.info("Kafka Producer 初始化成功")
        except Exception as e:
            logger.error(f"Kafka Producer 初始化失败: {e}")
            raise
    
    def on_connect(self, client, userdata, flags, rc):
        """MQTT 连接回调"""
        if rc == 0:
            logger.info("MQTT 连接成功")
            # 订阅主题
            topics = [
                ("milesight/join", 1),      # 设备加入消息
                ("milesight/uplink", 1),    # 设备上行数据
            ]
            
            for topic, qos in topics:
                result = client.subscribe(topic, qos)
                if result[0] == mqtt.MQTT_ERR_SUCCESS:
                    logger.info(f"成功订阅主题: {topic}")
                else:
                    logger.error(f"订阅主题失败: {topic}, 错误码: {result[0]}")
        else:
            logger.error(f"MQTT 连接失败, 错误码: {rc}")
    
    def on_message(self, client, userdata, msg):
        """MQTT 消息回调"""
        try:
            topic = msg.topic
            payload = msg.payload.decode('utf-8')
            logger.info(f"收到消息 - Topic: {topic}, Payload: {payload}")
            
            # 解析 JSON 数据
            try:
                data = json.loads(payload)
            except json.JSONDecodeError as e:
                logger.error(f"JSON 解析失败: {e}, Payload: {payload}")
                return
            
            # 处理不同类型的消息
            if topic == "milesight/join":
                self.handle_device_join(data)
            elif topic == "milesight/uplink":
                self.handle_device_uplink(data)
            else:
                logger.warning(f"未知主题: {topic}")
                
        except Exception as e:
            logger.error(f"处理消息时出错: {e}")
    
    def handle_device_join(self, data: Dict[str, Any]):
        """处理设备加入消息"""
        logger.info(f"设备加入: {data.get('deviceName')} ({data.get('devEUI')})")
        
        # 构造消息发送到 Kafka
        kafka_message = {
            'message_type': 'device_join',
            'timestamp': datetime.utcnow().isoformat(),
            'data': data
        }
        
        self.send_to_kafka('device_events', kafka_message, key=data.get('devEUI'))
    
    def handle_device_uplink(self, data: Dict[str, Any]):
        """处理设备上行数据"""
        dev_eui = data.get('devEUI')
        device_name = data.get('deviceName')
        
        logger.info(f"设备数据: {device_name} ({dev_eui})")
        
        # 判断消息类型
        if 'device_status' in data or 'ipso_version' in data:
            # 设备状态消息
            kafka_message = {
                'message_type': 'device_status',
                'timestamp': datetime.utcnow().isoformat(),
                'data': data
            }
            self.send_to_kafka('device_events', kafka_message, key=dev_eui)
            
        elif self.is_energy_data(data):
            # 能源数据消息 - 处理三相设备数据
            processed_data = self.process_three_phase_data(data)
            kafka_message = {
                'message_type': 'energy_data',
                'timestamp': datetime.utcnow().isoformat(),
                'data': processed_data
            }
            self.send_to_kafka('energy_data', kafka_message, key=dev_eui)
        else:
            # 其他类型消息
            logger.info(f"未识别的上行数据类型: {data}")
    
    def is_energy_data(self, data: Dict[str, Any]) -> bool:
        """判断是否为能源数据"""
        # 检查是否包含三相电流数据
        three_phase_current = any(key in data for key in [
            'current_chn1', 'current_chn2', 'current_chn3',
            'current_chn1_total', 'current_chn2_total', 'current_chn3_total'
        ])
        
        # 检查是否包含其他能源数据字段
        other_energy_fields = any(key in data for key in [
            'total_current', 'voltage_a', 'voltage_b', 'voltage_c',
            'current_a', 'current_b', 'current_c',
            'power_a', 'power_b', 'power_c',
            'total_power', 'power_factor', 'frequency', 'energy'
        ])
        
        return three_phase_current or other_energy_fields
    
    def process_three_phase_data(self, data: Dict[str, Any]) -> Dict[str, Any]:
        """处理三相设备数据，合并电流值"""
        processed_data = data.copy()
        
        # 检查是否为三相设备数据格式
        if any(key in data for key in ['current_chn1', 'current_chn2', 'current_chn3']):
            logger.info(f"检测到三相设备数据格式，开始处理合并")
            
            # 合并三相电流数据
            current_chn1 = float(data.get('current_chn1', 0))
            current_chn2 = float(data.get('current_chn2', 0))
            current_chn3 = float(data.get('current_chn3', 0))
            
            # 计算总电流
            total_current = current_chn1 + current_chn2 + current_chn3
            
            # 合并三相电流累计数据
            current_chn1_total = float(data.get('current_chn1_total', 0))
            current_chn2_total = float(data.get('current_chn2_total', 0))
            current_chn3_total = float(data.get('current_chn3_total', 0))
            
            # 计算总累计电流
            total_current_accumulated = current_chn1_total + current_chn2_total + current_chn3_total
            
            # 添加合并后的字段
            processed_data['current'] = total_current
            processed_data['total_current'] = total_current_accumulated
            
            logger.info(f"三相电流合并完成: current={total_current}, total_current={total_current_accumulated}")
            
            # 记录详细的合并信息
            logger.debug(f"电流合并详情: "
                        f"chn1={current_chn1}(累计:{current_chn1_total}), "
                        f"chn2={current_chn2}(累计:{current_chn2_total}), "
                        f"chn3={current_chn3}(累计:{current_chn3_total})")
        
        return processed_data
    
    def send_to_kafka(self, topic: str, message: Dict[str, Any], key: Optional[str] = None):
        """发送消息到 Kafka"""
        try:
            future = self.kafka_producer.send(topic, value=message, key=key)
            
            # 异步回调处理结果
            future.add_callback(lambda metadata: logger.debug(
                f"消息发送成功 - Topic: {metadata.topic}, Partition: {metadata.partition}, Offset: {metadata.offset}"
            ))
            future.add_errback(lambda exc: logger.error(f"消息发送失败: {exc}"))
            
        except KafkaError as e:
            logger.error(f"Kafka 发送错误: {e}")
        except Exception as e:
            logger.error(f"发送到 Kafka 时出错: {e}")
    
    def on_disconnect(self, client, userdata, rc):
        """MQTT 断开连接回调"""
        logger.warning(f"MQTT 连接断开, 错误码: {rc}")
    
    def on_log(self, client, userdata, level, buf):
        """MQTT 日志回调"""
        if level <= mqtt.MQTT_LOG_INFO:
            logger.debug(f"MQTT Log: {buf}")
    
    def start(self):
        """启动 MQTT 处理器"""
        try:
            logger.info("启动 MQTT 处理器...")
            
            # 连接 MQTT Broker
            self.mqtt_client.connect(
                self.config['MQTT_BROKER_HOST'],
                self.config['MQTT_BROKER_PORT'],
                60
            )
            
            # 开始循环处理
            self.mqtt_client.loop_forever()
            
        except KeyboardInterrupt:
            logger.info("收到中断信号，正在关闭...")
            self.stop()
        except Exception as e:
            logger.error(f"MQTT 处理器启动失败: {e}")
            raise
    
    def stop(self):
        """停止 MQTT 处理器"""
        logger.info("正在停止 MQTT 处理器...")
        
        if self.mqtt_client:
            self.mqtt_client.disconnect()
            self.mqtt_client.loop_stop()
        
        if self.kafka_producer:
            self.kafka_producer.flush()
            self.kafka_producer.close()
        
        logger.info("MQTT 处理器已停止")

def main():
    """主函数"""
    # 配置信息（实际使用时应该从环境变量或配置文件读取）
    config = {
        'MQTT_BROKER_HOST': 'localhost',
        'MQTT_BROKER_PORT': 1883,
        'MQTT_USERNAME': '',
        'MQTT_PASSWORD': '',
        'KAFKA_BOOTSTRAP_SERVERS': 'localhost:9092'
    }
    
    # 从环境变量更新配置
    import os
    config.update({
        'MQTT_BROKER_HOST': os.getenv('MQTT_BROKER_HOST', config['MQTT_BROKER_HOST']),
        'MQTT_BROKER_PORT': int(os.getenv('MQTT_BROKER_PORT', config['MQTT_BROKER_PORT'])),
        'MQTT_USERNAME': os.getenv('MQTT_USERNAME', config['MQTT_USERNAME']),
        'MQTT_PASSWORD': os.getenv('MQTT_PASSWORD', config['MQTT_PASSWORD']),
        'KAFKA_BOOTSTRAP_SERVERS': os.getenv('KAFKA_BOOTSTRAP_SERVERS', config['KAFKA_BOOTSTRAP_SERVERS'])
    })
    
    # 创建并启动处理器
    handler = MQTTHandler(config)
    handler.start()

if __name__ == '__main__':
    main()
