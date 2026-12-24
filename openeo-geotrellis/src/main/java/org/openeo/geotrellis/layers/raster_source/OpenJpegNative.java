package org.openeo.geotrellis.layers.raster_source;

import com.sun.jna.Callback;
import com.sun.jna.IntegerType;
import com.sun.jna.Library;
import com.sun.jna.Native;
import com.sun.jna.Pointer;
import com.sun.jna.Structure;
import com.sun.jna.ptr.PointerByReference;

/**
 * JNA bindings to libopenjp2 (OpenJPEG 2.x C API) for decoding JPEG2000 files and codestreams.
 */
public interface OpenJpegNative extends Library {

    int OPJ_TRUE = 1;
    int OPJ_FALSE = 0;

    int OPJ_CODEC_J2K = 0;
    int OPJ_CODEC_JP2 = 2;

    int OPJ_PATH_LEN = 4096;

    /**
     * Platform-width unsigned size_t matching OPJ_SIZE_T.
     */
    class SizeT extends IntegerType {
        public SizeT() {
            this(0L);
        }

        public SizeT(long value) {
            super(Native.SIZE_T_SIZE, value, true);
        }
    }

    interface OpjMsgCallback extends Callback {
        void invoke(String msg, Pointer clientData);
    }

    interface OpjStreamReadFn extends Callback {
        SizeT invoke(Pointer buffer, SizeT nbBytes, Pointer userData);
    }

    interface OpjStreamSkipFn extends Callback {
        long invoke(long nbBytes, Pointer userData);
    }

    interface OpjStreamSeekFn extends Callback {
        int invoke(long nbBytes, Pointer userData);
    }

    @Structure.FieldOrder({
        "cp_reduce",
        "cp_layer",
        "infile",
        "outfile",
        "decod_format",
        "cod_format",
        "DA_x0",
        "DA_x1",
        "DA_y0",
        "DA_y1",
        "m_verbose",
        "tile_index",
        "nb_tile_to_decode",
        "jpwl_correct",
        "jpwl_exp_comps",
        "jpwl_max_tiles",
        "flags"
    })
    class OpjDParameters extends Structure {
        public int cp_reduce;
        public int cp_layer;
        public byte[] infile = new byte[OPJ_PATH_LEN];
        public byte[] outfile = new byte[OPJ_PATH_LEN];
        public int decod_format;
        public int cod_format;
        public int DA_x0;
        public int DA_x1;
        public int DA_y0;
        public int DA_y1;
        public int m_verbose;
        public int tile_index;
        public int nb_tile_to_decode;
        public int jpwl_correct;
        public int jpwl_exp_comps;
        public int jpwl_max_tiles;
        public int flags;
    }

    @Structure.FieldOrder({
        "dx",
        "dy",
        "w",
        "h",
        "x0",
        "y0",
        "prec",
        "bpp",
        "sgnd",
        "resno_decoded",
        "factor",
        "data",
        "alpha"
    })
    class OpjImageComp extends Structure {
        public int dx;
        public int dy;
        public int w;
        public int h;
        public int x0;
        public int y0;
        public int prec;
        public int bpp;
        public int sgnd;
        public int resno_decoded;
        public int factor;
        public Pointer data;
        public short alpha;

        public OpjImageComp() {
            super();
        }

        public OpjImageComp(Pointer p) {
            super(p);
            read();
        }
    }

    @Structure.FieldOrder({
        "x0",
        "y0",
        "x1",
        "y1",
        "numcomps",
        "color_space",
        "comps",
        "icc_profile_buf",
        "icc_profile_len"
    })
    class OpjImage extends Structure {
        public int x0;
        public int y0;
        public int x1;
        public int y1;
        public int numcomps;
        public int color_space;
        public Pointer comps;
        public Pointer icc_profile_buf;
        public int icc_profile_len;

        public OpjImage() {
            super();
        }

        public OpjImage(Pointer p) {
            super(p);
            read();
        }

        public OpjImageComp[] getComponents() {
            if (comps == null || numcomps <= 0) {
                return new OpjImageComp[0];
            }
            OpjImageComp first = new OpjImageComp(comps);
            return (OpjImageComp[]) first.toArray(numcomps);
        }
    }

    String opj_version();

    Pointer opj_create_decompress(int format);

    void opj_destroy_codec(Pointer codec);

    void opj_set_default_decoder_parameters(OpjDParameters parameters);

    int opj_setup_decoder(Pointer codec, OpjDParameters parameters);

    int opj_codec_set_threads(Pointer codec, int numThreads);

    int opj_set_error_handler(Pointer codec, OpjMsgCallback handler, Pointer userData);

    int opj_set_warning_handler(Pointer codec, OpjMsgCallback handler, Pointer userData);

    int opj_set_info_handler(Pointer codec, OpjMsgCallback handler, Pointer userData);

    Pointer opj_stream_create(SizeT bufferSize, int isInput);

    void opj_stream_destroy(Pointer stream);

    void opj_stream_set_user_data(Pointer stream, Pointer data, Pointer freeFn);

    void opj_stream_set_user_data_length(Pointer stream, long dataLength);

    void opj_stream_set_read_function(Pointer stream, OpjStreamReadFn readFn);

    void opj_stream_set_skip_function(Pointer stream, OpjStreamSkipFn skipFn);

    void opj_stream_set_seek_function(Pointer stream, OpjStreamSeekFn seekFn);

    int opj_read_header(Pointer stream, Pointer codec, PointerByReference imageOut);

    int opj_set_decode_area(Pointer codec, Pointer image, int startX, int startY, int endX, int endY);

    int opj_decode(Pointer codec, Pointer stream, Pointer image);

    int opj_get_decoded_tile(Pointer codec, Pointer stream, Pointer image, int tileIndex);

    int opj_set_decoded_resolution_factor(Pointer codec, int resFactor);

    int opj_end_decompress(Pointer codec, Pointer stream);

    void opj_image_destroy(Pointer image);

    final class Loader {
        private static volatile OpenJpegNative cached;
        private static volatile Throwable loadError;

        private Loader() {}

        public static OpenJpegNative get() {
            OpenJpegNative instance = cached;
            if (instance != null) {
                return instance;
            }
            synchronized (Loader.class) {
                if (cached != null) {
                    return cached;
                }
                if (loadError != null) {
                    throw new UnsatisfiedLinkError("Failed to load libopenjp2: " + loadError.getMessage());
                }
                try {
                    cached = Native.load("openjp2", OpenJpegNative.class);
                    return cached;
                } catch (Throwable t) {
                    loadError = t;
                    throw t;
                }
            }
        }

        public static boolean isAvailable() {
            try {
                get().opj_version();
                return true;
            } catch (Throwable t) {
                return false;
            }
        }
    }
}
