# README - RabbitMQ Scripts Comparison

ไฟล์ในโฟลเดอร์ `rabbit/` แบ่งเป็น 2 กลุ่มหลัก: ตัวอย่างพื้นฐานจากบทเรียน (Hello World) และสคริปต์เวอร์ชันใหม่ที่เขียนขึ้นเพื่อทดสอบประสิทธิภาพจำนวนมาก การสรุปนี้ช่วยให้เห็นว่ามีการปรับแก้ตรงไหน และทำไปเพื่อจุดประสงค์ใด

## 1. Hello World (โค้ดต้นฉบับ)
- `1_HelloSent.py` และ `1_HelloReceive.py` เป็นตัวอย่างพื้นฐานสำหรับส่ง/รับข้อความชุดเล็ก
- ไม่มีการตั้งค่าเพิ่มเติม เช่น durability, prefetch หรือการวัดผล
- โค้ดมีเพียงตรรกะส่ง `"Hello World!"` และพิมพ์ข้อความที่ได้รับ

```python
# ตัวส่งแบบเดิม: rabbit/1_HelloSent.py
connection = pika.BlockingConnection(pika.ConnectionParameters('localhost'))
channel = connection.channel()
channel.queue_declare(queue='hello')
channel.basic_publish(exchange='', routing_key='hello', body='Hello World!')
print(" [x] Sent 'Hello World!'")
connection.close()
```

```python
# ตัวรับแบบเดิม: rabbit/1_HelloReceive.py
channel.queue_declare(queue='hello')
channel.basic_consume(queue='hello', on_message_callback=callback, auto_ack=True)
print(' [*] Waiting for messages. To exit press CTRL+C')
channel.start_consuming()
```

## 2. สคริปต์สำหรับทดสอบประสิทธิภาพ (โค้ดใหม่)
เมื่อเพิ่มความซับซ้อนของงาน (100,000 ข้อความ, workers หลายตัว) จึงสร้างสคริปต์ใหม่ 2 ไฟล์:
- `performance_producer.py`: ปรับให้กำหนดจำนวนและขนาดข้อความได้ พร้อมบันทึก throughput (`rabbit/performance_producer.py:1-91`)
- `consumer_performance.py`: รองรับ worker หลายตัว, ใช้ durable queue, ควบคุม prefetch, และบันทึกสถิติการบริโภค (`rabbit/consumer_performance.py:1-204`)

ตัวอย่างจุดปรับที่สำคัญ:

```diff
@@
- channel.queue_declare(queue='hello')
- channel.basic_publish(exchange='', routing_key='hello', body='Hello World!')
+ queue_name = 'task_queue'
+ channel.queue_declare(queue=queue_name, durable=True)
+
+ message = create_message(args.size, i)
+ channel.basic_publish(
+     exchange='',
+     routing_key=queue_name,
+     body=json.dumps(message),
+     properties=pika.BasicProperties(delivery_mode=2)
+ )
```

```diff
@@
- channel.basic_consume(queue='hello', on_message_callback=callback, auto_ack=True)
- channel.start_consuming()
+ channel.basic_qos(prefetch_count=10)
+ channel.basic_consume(queue=queue_name, on_message_callback=callback)
+ channel.start_consuming()
```

## 3. ตารางเปรียบเทียบความแตกต่างหลัก
| ประเด็น | Hello World เดิม | เวอร์ชันทดสอบประสิทธิภาพ |
|---------|-------------------|------------------------------|
| Queue name | `hello` (non-durable) | `task_queue` (durable) |
| Payload | สตริงคงที่ "Hello World!" | JSON ขนาดปรับตาม `--size` |
| จำนวนข้อความ | 1 ข้อความจากตัวอย่าง | `--messages` (ค่าตั้งต้น 100,000) |
| การยืนยันผล | `auto_ack=True` | `basic_ack` หลังประมวลผล |
| ควบคุมความเร็ว | ไม่มี | ลด `time.sleep` เหลือ 0.1ms และรายงาน progress |
| ความยืดหยุ่น | ไม่มีพารามิเตอร์ | มี CLI (`--size`, `--messages`, `--workers`) |
| การบันทึกผล | ไม่มี | สร้างไฟล์ JSON throughput |

## 4. เหตุผลที่ต้องปรับปรุง
1. **รองรับโหลดสูง**: ตัวอย่างเดิมส่งเพียง 1 ข้อความ ไม่สามารถวัด performance ได้
2. **ความทนทานของคิว**: เพิ่ม `durable=True` และ `delivery_mode=2` เพื่อกันข้อมูลหายเมื่อ broker ล่ม
3. **ควบคุมการทำงานหลาย worker**: ใช้ `prefetch_count` และ thread หลายตัวเพื่อเทียบกับ Kafka ที่ทำงานแบบ parallel
4. **การวัดผลแบบเป็นระบบ**: มีการบันทึก throughput และ progress เพื่อนำไปสร้างกราฟวิเคราะห์

## 5. วิธีเรียกใช้งานสคริปต์ใหม่
1. เปิด RabbitMQ server ที่ `localhost`
2. รัน producer พร้อมระบุขนาดและจำนวนข้อความ เช่น:
   ```bash
   python rabbit/performance_producer.py --size 0.5 --messages 100000
   ```
3. รัน consumer พร้อมจำนวน worker ที่ต้องการ:
   ```bash
   python rabbit/consumer_performance.py --size 0.5 --workers 4 --messages 100000
   ```
4. หลังจบการทดสอบ จะได้ไฟล์ `rabbitmq_producer_<size>kb_results.json` และ `rabbitmq_consumer_<size>kb_results.json` สำหรับนำไปวิเคราะห์ต่อ

เอกสารนี้ช่วยให้เห็นภาพรวมการพัฒนาโค้ด RabbitMQ จากตัวอย่างพื้นฐานสู่เวอร์ชันที่เหมาะสำหรับการทดสอบประสิทธิภาพในงานวิจัย/โครงการนี้
