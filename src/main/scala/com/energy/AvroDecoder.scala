package com.energy

import org.apache.avro.Schema
import org.apache.avro.generic.{GenericDatumReader, GenericRecord}
import org.apache.avro.io.DecoderFactory

object AvroDecoder {

  lazy val schema: Schema = {
    val stream = getClass.getResourceAsStream("/meter_reading.avsc")
    if (stream == null) throw new IllegalStateException("meter_reading.avsc NOT FOUND")
    new Schema.Parser().parse(stream)
  }

  def decode(bytes: Array[Byte]): String = {
    try {
      val reader = new GenericDatumReader[GenericRecord](schema)
      val decoder = DecoderFactory.get().binaryDecoder(bytes, null)
      val record = reader.read(null, decoder)
      record.toString        // returns JSON string
    } catch {
      case e: Throwable =>
        println(s"[AvroDecoder] Decode failed: ${e.getMessage}")
        null
    }
  }
}
