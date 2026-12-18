package geopyspark.geotrellis.protobufs

import geopyspark.util.ProtoBufCodec
import geotrellis.raster.{PaddedTile, _}
import protos.tileMessages._


trait TileProtoBuf {
  implicit def tileProtoBufCodec: ProtoBufCodec[Tile, ProtoTile] = new ProtoBufCodec[Tile, ProtoTile] {
    private def cellTypeToMessage(ct: CellType): ProtoCellType = {
      ct match {
        case BitCellType =>
          ProtoCellType(ProtoCellType.DataType.BIT, Byte.MinValue, false)

        case ByteConstantNoDataCellType =>
          ProtoCellType(ProtoCellType.DataType.BYTE, Byte.MinValue, true)
        case ByteCellType =>
          ProtoCellType(ProtoCellType.DataType.BYTE, hasNoData = false)
        case ByteUserDefinedNoDataCellType(v) =>
          ProtoCellType(ProtoCellType.DataType.BYTE, v, true)

        case UByteConstantNoDataCellType =>
          ProtoCellType(ProtoCellType.DataType.UBYTE, 0, true)
        case UByteCellType =>
          ProtoCellType(ProtoCellType.DataType.UBYTE, hasNoData = false)
        case UByteUserDefinedNoDataCellType(v) =>
          ProtoCellType(ProtoCellType.DataType.UBYTE, v, true)

        case ShortConstantNoDataCellType =>
          ProtoCellType(ProtoCellType.DataType.SHORT, Short.MinValue, true)
        case ShortCellType =>
          ProtoCellType(ProtoCellType.DataType.SHORT, hasNoData = false)
        case ShortUserDefinedNoDataCellType(v) =>
          ProtoCellType(ProtoCellType.DataType.SHORT, v, true)

        case UShortConstantNoDataCellType =>
          ProtoCellType(ProtoCellType.DataType.USHORT, 0, true)
        case UShortCellType =>
          ProtoCellType(ProtoCellType.DataType.USHORT, hasNoData = false)
        case UShortUserDefinedNoDataCellType(v) =>
          ProtoCellType(ProtoCellType.DataType.USHORT, v, true)

        case IntConstantNoDataCellType =>
          ProtoCellType(ProtoCellType.DataType.INT, Int.MinValue, true)
        case IntCellType =>
          ProtoCellType(ProtoCellType.DataType.INT, hasNoData = false)
        case IntUserDefinedNoDataCellType(v) =>
          ProtoCellType(ProtoCellType.DataType.INT, v, true)

        case FloatConstantNoDataCellType =>
          ProtoCellType(ProtoCellType.DataType.FLOAT, Float.NaN, true)
        case FloatCellType =>
          ProtoCellType(ProtoCellType.DataType.FLOAT, hasNoData = false)
        case FloatUserDefinedNoDataCellType(v) =>
          ProtoCellType(ProtoCellType.DataType.FLOAT, v, true)

        case DoubleConstantNoDataCellType =>
          ProtoCellType(ProtoCellType.DataType.DOUBLE, Double.NaN, true)
        case DoubleCellType =>
          ProtoCellType(ProtoCellType.DataType.DOUBLE, hasNoData = false)
        case DoubleUserDefinedNoDataCellType(v) =>
          ProtoCellType(ProtoCellType.DataType.DOUBLE, v, true)
      }
    }

    private def messageToCellType(ctm: ProtoCellType): CellType = {
      ctm match {
        case ProtoCellType(ProtoCellType.DataType.BIT, nd, false, _) =>
          BitCellType

        case ProtoCellType(ProtoCellType.DataType.BYTE, nd, true, _) =>
          ByteCells.withNoData(Some(nd.toByte))
        case ProtoCellType(ProtoCellType.DataType.BYTE, nd, false, _) =>
          ByteCells.withNoData(None)

        case ProtoCellType(ProtoCellType.DataType.UBYTE, nd, true, _) =>
          UByteCells.withNoData(Some(nd.toByte))
        case ProtoCellType(ProtoCellType.DataType.UBYTE, nd, false, _) =>
          UByteCells.withNoData(None)

        case ProtoCellType(ProtoCellType.DataType.SHORT, nd, true, _) =>
          ShortCells.withNoData(Some(nd.toShort))
        case ProtoCellType(ProtoCellType.DataType.SHORT, nd, false, _) =>
          ShortCells.withNoData(None)

        case ProtoCellType(ProtoCellType.DataType.USHORT, nd, true, _) =>
          UShortCells.withNoData(Some(nd.toShort))
        case ProtoCellType(ProtoCellType.DataType.USHORT, nd, false, _) =>
          UShortCells.withNoData(None)

        case ProtoCellType(ProtoCellType.DataType.INT, nd, true, _) =>
          IntCells.withNoData(Some(nd.toInt))
        case ProtoCellType(ProtoCellType.DataType.INT, nd, false, _) =>
          IntCells.withNoData(None)

        case ProtoCellType(ProtoCellType.DataType.FLOAT, nd, true, _) =>
          FloatCells.withNoData(Some(nd.toFloat))
        case ProtoCellType(ProtoCellType.DataType.FLOAT, nd, false, _) =>
          FloatCells.withNoData(None)

        case ProtoCellType(ProtoCellType.DataType.DOUBLE, nd, true, _) =>
          DoubleCells.withNoData(Some(nd.toDouble))
        case ProtoCellType(ProtoCellType.DataType.DOUBLE, nd, false, _) =>
          DoubleCells.withNoData(None)

        case other =>
          throw new IllegalArgumentException(s"Unsupported ProtoCellType: $other")
      }
    }

    def encode(targetTile: Tile): ProtoTile = {
      val protoCellType = cellTypeToMessage(targetTile.cellType)

      val tile =
        targetTile match {
          case padded: PaddedTile =>
            val chunk = padded.chunk
            if (chunk.cols != padded.cols || chunk.rows != padded.rows)
              padded.toArrayTile()
            else
              chunk
          case _ => targetTile
        }

      val initialProtoTile =
        ProtoTile(
          cols = tile.cols,
          rows = tile.rows,
          cellType = Some(protoCellType))

      protoCellType.dataType.toString match {
        case "BIT" =>
          initialProtoTile.withUint32Cells(tile.mutable.toArray().toIndexedSeq)
        case "BYTE" =>
          initialProtoTile.withSint32Cells(tile.mutable.interpretAs(ByteCellType).toArray().toIndexedSeq)
        case "UBYTE" =>
          initialProtoTile.withUint32Cells(tile.mutable.interpretAs(UByteCellType).toArray().toIndexedSeq)
        case "SHORT" =>
          initialProtoTile.withSint32Cells(tile.mutable.interpretAs(ShortCellType).toArray().toIndexedSeq)
        case "USHORT" =>
          initialProtoTile.withUint32Cells(tile.mutable.interpretAs(UShortCellType).toArray().toIndexedSeq)
        case "INT" =>
          initialProtoTile.withSint32Cells(tile.mutable.toArray().toIndexedSeq)
        case "FLOAT" =>
          initialProtoTile.withFloatCells(tile.mutable.asInstanceOf[FloatArrayTile].array.toIndexedSeq)
        case "DOUBLE" =>
          initialProtoTile.withDoubleCells(tile.mutable.asInstanceOf[DoubleArrayTile].array.toIndexedSeq)
      }
    }

    def decode(message: ProtoTile): Tile = {
      val messageCellType = message.cellType.get
      val ct = messageToCellType(messageCellType)

      message.cellType.get.dataType.toString match {
        case ("BYTE" | "SHORT" | "INT") =>
          RawArrayTile(message.sint32Cells.toArray, message.cols, message.rows).interpretAs(ct)
        case ("BIT" | "UBYTE" | "USHORT") =>
          RawArrayTile(message.uint32Cells.toArray, message.cols, message.rows).interpretAs(ct)
        case "FLOAT" =>
          ArrayTile(message.floatCells.toArray, message.cols, message.rows).interpretAs(ct)
        case "DOUBLE" =>
          ArrayTile(message.doubleCells.toArray, message.cols, message.rows).interpretAs(ct)
      }
    }
  }
}


object TileProtoBuf extends TileProtoBuf
