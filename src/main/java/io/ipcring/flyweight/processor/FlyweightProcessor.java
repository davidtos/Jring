package io.ipcring.flyweight.processor;

import io.ipcring.flyweight.FixedBytes;
import io.ipcring.flyweight.FixedString;
import io.ipcring.flyweight.Flyweight;

import javax.annotation.processing.AbstractProcessor;
import javax.annotation.processing.RoundEnvironment;
import javax.annotation.processing.SupportedAnnotationTypes;
import javax.lang.model.SourceVersion;
import javax.lang.model.element.Element;
import javax.lang.model.element.ElementKind;
import javax.lang.model.element.ExecutableElement;
import javax.lang.model.element.Modifier;
import javax.lang.model.element.NestingKind;
import javax.lang.model.element.TypeElement;
import javax.lang.model.type.TypeKind;
import javax.lang.model.type.TypeMirror;
import javax.tools.Diagnostic;
import javax.tools.JavaFileObject;
import java.io.IOException;
import java.io.Writer;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * Generates fixed-layout flyweight view classes for {@link Flyweight} interfaces.
 *
 * <p>The generated class is a pure FFM view: it stores a {@code MemorySegment},
 * a cached {@link java.nio.ByteBuffer} over the same bytes, and an absolute
 * base offset.  Every getter is one absolute ByteBuffer read.  Producers and
 * consumers operate on the same bytes with no schema marshalling step.
 */
@SupportedAnnotationTypes({
        "io.ipcring.flyweight.Flyweight",
        "io.ipcring.flyweight.FixedString",
        "io.ipcring.flyweight.FixedBytes"
})
public final class FlyweightProcessor extends AbstractProcessor {

    private enum Kind {
        BYTE(1, 1), BOOLEAN(1, 1), SHORT(2, 2), CHAR(2, 2),
        INT(4, 4), FLOAT(4, 4), LONG(8, 8), DOUBLE(8, 8),
        STRING(4, 4), BYTES(4, 4);

        final int align;
        int size;

        Kind(int size, int align) {
            this.size = size;
            this.align = align;
        }
    }

    private static final class Field {
        String name;
        Kind kind;
        int offset;
        int size;
        int maxBytes;
    }

    @Override
    public SourceVersion getSupportedSourceVersion() {
        return SourceVersion.latestSupported();
    }

    @Override
    public boolean process(Set<? extends TypeElement> annotations, RoundEnvironment roundEnv) {
        for (TypeElement annotation : annotations) {
            if (!annotation.getQualifiedName().contentEquals("io.ipcring.flyweight.Flyweight")) {
                continue;
            }
            for (Element element : roundEnv.getElementsAnnotatedWith(annotation)) {
                if (!(element instanceof TypeElement type)) {
                    continue;
                }
                try {
                    processType(type);
                } catch (AbortProcessingException e) {
                    // diagnostic already emitted
                } catch (IOException e) {
                    error(type, "could not write generated source: " + e);
                }
            }
        }
        return true;
    }

    private void processType(TypeElement type) throws IOException {
        Flyweight flyweight = type.getAnnotation(Flyweight.class);
        if (flyweight == null) {
            return;
        }
        if (type.getKind() != ElementKind.INTERFACE) {
            error(type, "@Flyweight must annotate an interface");
            return;
        }
        if (type.getNestingKind() != NestingKind.TOP_LEVEL) {
            error(type, "@Flyweight interfaces must be top-level types");
            return;
        }
        if (!type.getTypeParameters().isEmpty()) {
            error(type, "@Flyweight interfaces cannot have type parameters");
            return;
        }
        if (!type.getInterfaces().isEmpty()) {
            error(type, "@Flyweight interfaces cannot extend other interfaces (declare every field here)");
            return;
        }
        if (flyweight.id() <= 0) {
            error(type, "@Flyweight id must be > 0 (0 is the ring padding marker)");
            return;
        }

        List<Field> fields = new ArrayList<>();
        for (Element enclosed : type.getEnclosedElements()) {
            if (enclosed.getKind() != ElementKind.METHOD) {
                continue;
            }
            ExecutableElement method = (ExecutableElement) enclosed;
            if (method.getModifiers().contains(Modifier.STATIC)
                    || method.getModifiers().contains(Modifier.DEFAULT)
                    || method.getModifiers().contains(Modifier.PRIVATE)) {
                error(method, "@Flyweight getters must be abstract interface methods");
                return;
            }
            if (!method.getParameters().isEmpty()) {
                error(method, "@Flyweight getters must take no arguments");
                return;
            }
            if (!method.getThrownTypes().isEmpty()) {
                error(method, "@Flyweight getters must not throw checked exceptions");
                return;
            }
            Field field = fieldFor(type, method);
            if (field == null) {
                return;
            }
            fields.add(field);
        }
        if (fields.isEmpty()) {
            error(type, "@Flyweight interface must declare at least one getter");
            return;
        }
        for (int i = 0; i < fields.size(); i++) {
            for (int j = i + 1; j < fields.size(); j++) {
                if (fields.get(i).name.equals(fields.get(j).name)) {
                    error(type, "duplicate flyweight field " + fields.get(i).name);
                    return;
                }
            }
        }

        int offset = 0;
        for (Field field : fields) {
            offset = align(offset, field.kind.align);
            field.offset = offset;
            offset += field.size;
        }
        int byteSize = align(offset, 8);
        long schemaHash = schemaHash(type.getSimpleName().toString(), flyweight.id(), fields);
        String generated = generate(type, flyweight, fields, byteSize, schemaHash);

        String pkg = processingEnv.getElementUtils().getPackageOf(type).getQualifiedName().toString();
        String name = type.getSimpleName() + "Flyweight";
        JavaFileObject file = processingEnv.getFiler().createSourceFile(
                pkg.isEmpty() ? name : pkg + "." + name, type);
        try (Writer writer = file.openWriter()) {
            writer.write(generated);
        }
    }

    private Field fieldFor(TypeElement owner, ExecutableElement method) {
        TypeMirror returnType = method.getReturnType();
        TypeKind kind = returnType.getKind();
        Kind fieldKind;
        int maxBytes = 0;
        FixedString fixedString = method.getAnnotation(FixedString.class);
        FixedBytes fixedBytes = method.getAnnotation(FixedBytes.class);

        if (kind == TypeKind.BYTE) {
            fieldKind = Kind.BYTE;
        } else if (kind == TypeKind.BOOLEAN) {
            fieldKind = Kind.BOOLEAN;
        } else if (kind == TypeKind.SHORT) {
            fieldKind = Kind.SHORT;
        } else if (kind == TypeKind.CHAR) {
            fieldKind = Kind.CHAR;
        } else if (kind == TypeKind.INT) {
            fieldKind = Kind.INT;
        } else if (kind == TypeKind.FLOAT) {
            fieldKind = Kind.FLOAT;
        } else if (kind == TypeKind.LONG) {
            fieldKind = Kind.LONG;
        } else if (kind == TypeKind.DOUBLE) {
            fieldKind = Kind.DOUBLE;
        } else if (returnType.toString().equals("java.lang.String")) {
            if (fixedString == null) {
                error(method, "String fields need @FixedString(maxBytes = ...)");
                return null;
            }
            if (fixedBytes != null) {
                error(method, "use either @FixedString or @FixedBytes, not both");
                return null;
            }
            fieldKind = Kind.STRING;
            maxBytes = fixedString.maxBytes();
        } else if (returnType.toString().equals("java.lang.foreign.MemorySegment")) {
            if (fixedBytes == null) {
                error(method, "MemorySegment fields need @FixedBytes(maxBytes = ...)");
                return null;
            }
            if (fixedString != null) {
                error(method, "use either @FixedString or @FixedBytes, not both");
                return null;
            }
            fieldKind = Kind.BYTES;
            maxBytes = fixedBytes.maxBytes();
        } else {
            error(method, "unsupported @Flyweight field type " + returnType
                    + " (supported: primitives, String with @FixedString, MemorySegment with @FixedBytes)");
            return null;
        }

        Field field = new Field();
        field.name = method.getSimpleName().toString();
        field.kind = fieldKind;
        if (fieldKind == Kind.STRING || fieldKind == Kind.BYTES) {
            if (maxBytes < 0 || maxBytes % 4 != 0) {
                error(method, "maxBytes must be a non-negative multiple of 4");
                return null;
            }
            field.maxBytes = maxBytes;
            field.size = 4 + maxBytes;
        } else {
            field.size = fieldKind.size;
        }
        return field;
    }

    private String generate(TypeElement type, Flyweight flyweight, List<Field> fields,
                            int byteSize, long schemaHash) {
        String pkg = processingEnv.getElementUtils().getPackageOf(type).getQualifiedName().toString();
        String simple = type.getSimpleName().toString();
        String generated = simple + "Flyweight";
        boolean isPublic = type.getModifiers().contains(Modifier.PUBLIC);
        String name = flyweight.name().isEmpty() ? simple : flyweight.name();

        StringBuilder out = new StringBuilder(8192);
        if (!pkg.isEmpty()) {
            out.append("package ").append(pkg).append(";\n\n");
        }
        out.append("""
                // Generated by io.ipcring.flyweight.processor.FlyweightProcessor. Do not edit.
                import java.lang.foreign.GroupLayout;
                import java.lang.foreign.MemoryLayout;
                import java.lang.foreign.MemorySegment;
                import java.nio.ByteBuffer;
                import java.nio.ByteOrder;
                import java.nio.charset.StandardCharsets;

                import io.ipcring.RawMemory;

                import static java.lang.foreign.ValueLayout.*;

                """);
        out.append("/** Zero-copy positional view over a {@link ").append(simple).append("} record. */\n");
        out.append(isPublic ? "public " : "").append("final class ").append(generated)
                .append(" implements ").append(simple).append(" {\n\n");
        out.append("    public static final int TYPE = ").append(flyweight.id()).append(";\n");
        out.append("    public static final String NAME = \"").append(escape(name)).append("\";\n");
        out.append("    public static final int BYTE_SIZE = ").append(byteSize).append(";\n");
        out.append("    public static final long SCHEMA_HASH = 0x")
                .append(Long.toHexString(schemaHash)).append("L;\n\n");

        // Layout
        out.append("    public static final GroupLayout LAYOUT = MemoryLayout.structLayout(\n");
        int cursor = 0;
        List<String> layoutParts = new ArrayList<>();
        for (Field f : fields) {
            if (f.offset > cursor) {
                layoutParts.add("MemoryLayout.paddingLayout(" + (f.offset - cursor) + ")");
            }
            layoutParts.add(layoutExpr(f));
            cursor = f.offset + f.size;
        }
        if (cursor < byteSize) {
            layoutParts.add("MemoryLayout.paddingLayout(" + (byteSize - cursor) + ")");
        }
        for (int i = 0; i < layoutParts.size(); i++) {
            out.append("        ").append(layoutParts.get(i));
            if (i + 1 < layoutParts.size()) {
                out.append(",");
            }
            out.append("\n");
        }
        out.append("    ).withName(\"").append(escape(simple)).append("\");\n\n");

        // Offsets + raw JAVA_* VarHandles.  A group-layout VarHandle
        // (`LAYOUT.varHandle(groupElement(...))`) performs enclosing-layout
        // validation on every access; a JFR profile of the first build showed
        // checkEnclosingLayout/VarHandleGuards as a top frame.  The raw
        // handles keep the bounds check but remove that per-field layout
        // validation.  LAYOUT is still emitted for introspection and schema
        // checks.
        for (Field f : fields) {
            String up = upper(f.name);
            out.append("    public static final int OFF_").append(up).append(" = ")
                    .append(f.offset).append(";\n");
            if (f.kind == Kind.STRING || f.kind == Kind.BYTES) {
                out.append("    public static final int OFF_").append(up).append("_BYTES = ")
                        .append(f.offset + 4).append(";\n");
            }
        }
        out.append("\n    private MemorySegment segment;\n");
        out.append("    private MemorySegment bufferSource;\n");
        out.append("    private ByteBuffer buffer;\n");
        out.append("    private long segmentAddress;\n");
        out.append("    private long base;\n");
        out.append("    private long rawBase;\n\n");

        out.append("    /** Re-points this view at a record. Returns {@code this}; no allocation. */\n");
        out.append("    public ").append(generated).append(" wrap(MemorySegment segment, long base) {\n");
        out.append("        this.segment = segment;\n");
        out.append("        if (segment != bufferSource) {\n");
        out.append("            this.buffer = segment.asByteBuffer().order(ByteOrder.nativeOrder());\n");
        out.append("            this.bufferSource = segment;\n");
        out.append("            this.segmentAddress = RawMemory.ENABLED ? segment.address() : 0L;\n");
        out.append("        }\n");
        out.append("        this.base = base;\n");
        out.append("        this.rawBase = segmentAddress + base;\n");
        out.append("        return this;\n    }\n\n");
        out.append("    /** Allocating convenience; prefer {@code wrap} on a reused instance. */\n");
        out.append("    public static ").append(generated).append(" of(MemorySegment segment, long base) {\n");
        out.append("        return new ").append(generated).append("().wrap(segment, base);\n    }\n\n");
        out.append("    public MemorySegment segment() { return segment; }\n");
        out.append("    public long base() { return base; }\n\n");

        out.append("    /** Zeroes every byte of the record (useful after a claim). */\n");
        out.append("    public void clear() {\n");
        out.append("        for (int o = 0; o < BYTE_SIZE; o += 8) {\n");
        out.append("            if (RawMemory.ENABLED) {\n");
        out.append("                RawMemory.putLong(rawBase + o, 0L);\n");
        out.append("            } else {\n");
        out.append("                buffer.putLong((int) (base + o), 0L);\n");
        out.append("            }\n");
        out.append("        }\n");
        out.append("    }\n\n");

        for (Field f : fields) {
            emitAccessors(out, f);
        }

        // toString (allocates; debugging only)
        out.append("    @Override\n    public String toString() {\n");
        out.append("        return \"").append(escape(simple)).append("{\"");
        for (int i = 0; i < fields.size(); i++) {
            Field f = fields.get(i);
            if (i == 0) {
                out.append(" + \"").append(f.name).append("=\" + ");
            } else {
                out.append(" + \", ").append(f.name).append("=\" + ");
            }
            if (f.kind == Kind.STRING) {
                out.append("\"\\\"\" + ").append(f.name).append("() + \"\\\"\"");
            } else if (f.kind == Kind.BYTES) {
                out.append(f.name).append("Length()");
            } else {
                out.append(f.name).append("()");
            }
        }
        out.append(" + \"}\";\n    }\n");
        out.append("}\n");
        return out.toString();
    }

    private void emitAccessors(StringBuilder out, Field f) {
        String up = upper(f.name);
        String type = switch (f.kind) {
            case BYTE -> "byte";
            case BOOLEAN -> "boolean";
            case SHORT -> "short";
            case CHAR -> "char";
            case INT -> "int";
            case FLOAT -> "float";
            case LONG -> "long";
            case DOUBLE -> "double";
            case STRING -> "String";
            case BYTES -> "MemorySegment";
        };
        String setter = "set" + capitalize(f.name);

        if (f.kind == Kind.STRING) {
            out.append("    @Override\n    public String ").append(f.name).append("() {\n");
            out.append("        int len = ").append(f.name).append("Length();\n");
            out.append("        if (len == 0) return \"\";\n");
            out.append("        byte[] bytes = new byte[len];\n");
            out.append("        MemorySegment.copy(segment, JAVA_BYTE, base + OFF_").append(up)
                    .append("_BYTES, bytes, 0, len);\n");
            out.append("        return new String(bytes, StandardCharsets.UTF_8);\n    }\n\n");
            out.append("    public int ").append(f.name).append("Length() {\n");
            out.append("        int len = buffer.getInt((int) (base + OFF_").append(up).append("));\n");
            out.append("        if (len < 0 || len > ").append(f.maxBytes)
                    .append(") throw new IllegalStateException(\"corrupt ").append(f.name)
                    .append(" length \" + len);\n");
            out.append("        return len;\n    }\n\n");
            out.append("    /** Zero-copy UTF-8 bytes; valid while the ring record is not overwritten. */\n");
            out.append("    public MemorySegment ").append(f.name).append("Bytes() {\n");
            out.append("        return segment.asSlice(base + OFF_").append(up)
                    .append("_BYTES, ").append(f.name).append("Length());\n    }\n\n");
            out.append("    public void ").append(setter).append("(String value) {\n");
            out.append("        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);\n");
            out.append("        if (bytes.length > ").append(f.maxBytes).append(") throw new IllegalArgumentException(\"")
                    .append(f.name).append(" exceeds ").append(f.maxBytes).append(" UTF-8 bytes: \" + bytes.length);\n");
            out.append("        buffer.putInt((int) (base + OFF_").append(up)
                    .append("), bytes.length);\n");
            out.append("        MemorySegment.copy(bytes, 0, segment, JAVA_BYTE, base + OFF_")
                    .append(up).append("_BYTES, bytes.length);\n    }\n\n");
            return;
        }

        if (f.kind == Kind.BYTES) {
            out.append("    @Override\n    public MemorySegment ").append(f.name).append("() {\n");
            out.append("        return segment.asSlice(base + OFF_").append(up).append("_BYTES, ")
                    .append(f.name).append("Length());\n    }\n\n");
            out.append("    public int ").append(f.name).append("Length() {\n");
            out.append("        int len = buffer.getInt((int) (base + OFF_").append(up).append("));\n");
            out.append("        if (len < 0 || len > ").append(f.maxBytes)
                    .append(") throw new IllegalStateException(\"corrupt ").append(f.name)
                    .append(" length \" + len);\n");
            out.append("        return len;\n    }\n\n");
            out.append("    public void ").append(setter).append("(byte[] value) {\n");
            out.append("        if (value.length > ").append(f.maxBytes)
                    .append(") throw new IllegalArgumentException(\"").append(f.name)
                    .append(" exceeds ").append(f.maxBytes).append(" bytes: \" + value.length);\n");
            out.append("        buffer.putInt((int) (base + OFF_").append(up)
                    .append("), value.length);\n");
            out.append("        MemorySegment.copy(value, 0, segment, JAVA_BYTE, base + OFF_")
                    .append(up).append("_BYTES, value.length);\n    }\n\n");
            return;
        }

        // primitives: a ByteBuffer view over the same mapping.  The FFM
        // VarHandle path validates enclosing layout, bounds, alignment,
        // session state and read-only state on every field access; for a
        // 48-byte record that dominates the producer loop.  The ByteBuffer
        // absolute get/put is a bounds check plus an intrinsic.
        String get = switch (f.kind) {
            case BYTE -> "get";
            case BOOLEAN -> "get";
            case SHORT -> "getShort";
            case CHAR -> "getChar";
            case INT -> "getInt";
            case FLOAT -> "getFloat";
            case LONG -> "getLong";
            case DOUBLE -> "getDouble";
            default -> throw new IllegalArgumentException();
        };
        String put = switch (f.kind) {
            case BYTE -> "put";
            case BOOLEAN -> "put";
            case SHORT -> "putShort";
            case CHAR -> "putChar";
            case INT -> "putInt";
            case FLOAT -> "putFloat";
            case LONG -> "putLong";
            case DOUBLE -> "putDouble";
            default -> throw new IllegalArgumentException();
        };
        String rawGet = switch (f.kind) {
            case BYTE, BOOLEAN -> "getByte";
            case SHORT -> "getShort";
            case CHAR -> "getChar";
            case INT -> "getInt";
            case FLOAT -> "getFloat";
            case LONG -> "getLong";
            case DOUBLE -> "getDouble";
            default -> throw new IllegalArgumentException();
        };
        String rawPut = switch (f.kind) {
            case BYTE, BOOLEAN -> "putByte";
            case SHORT -> "putShort";
            case CHAR -> "putChar";
            case INT -> "putInt";
            case FLOAT -> "putFloat";
            case LONG -> "putLong";
            case DOUBLE -> "putDouble";
            default -> throw new IllegalArgumentException();
        };
        out.append("    @jdk.internal.vm.annotation.ForceInline\n");
        out.append("    @Override\n    public ").append(type).append(" ").append(f.name).append("() {\n");
        if (f.kind == Kind.BOOLEAN) {
            out.append("        return RawMemory.ENABLED\n");
            out.append("                ? RawMemory.getByte(rawBase + OFF_").append(up).append(") != 0\n");
            out.append("                : buffer.get((int) (base + OFF_").append(up).append(")) != 0;\n");
        } else {
            out.append("        return RawMemory.ENABLED\n");
            out.append("                ? RawMemory.").append(rawGet).append("(rawBase + OFF_")
                    .append(up).append(")\n");
            out.append("                : buffer.").append(get).append("((int) (base + OFF_")
                    .append(up).append("));\n");
        }
        out.append("    }\n\n");
        out.append("    @jdk.internal.vm.annotation.ForceInline\n");
        out.append("    public void ").append(setter).append("(").append(type).append(" value) {\n");
        if (f.kind == Kind.BOOLEAN) {
            out.append("        if (RawMemory.ENABLED) {\n");
            out.append("            RawMemory.putByte(rawBase + OFF_").append(up)
                    .append(", (byte) (value ? 1 : 0));\n");
            out.append("        } else {\n");
            out.append("            buffer.put((int) (base + OFF_").append(up)
                    .append("), (byte) (value ? 1 : 0));\n");
            out.append("        }\n");
        } else {
            out.append("        if (RawMemory.ENABLED) {\n");
            out.append("            RawMemory.").append(rawPut).append("(rawBase + OFF_")
                    .append(up).append(", value);\n");
            out.append("        } else {\n");
            out.append("            buffer.").append(put).append("((int) (base + OFF_")
                    .append(up).append("), value);\n");
            out.append("        }\n");
        }
        out.append("    }\n\n");
    }

    private String layoutExpr(Field f) {
        return switch (f.kind) {
            case BYTE -> "JAVA_BYTE.withName(\"" + f.name + "\")";
            case BOOLEAN -> "JAVA_BYTE.withName(\"" + f.name + "\")";
            case SHORT -> "JAVA_SHORT.withName(\"" + f.name + "\")";
            case CHAR -> "JAVA_CHAR.withName(\"" + f.name + "\")";
            case INT -> "JAVA_INT.withName(\"" + f.name + "\")";
            case FLOAT -> "JAVA_FLOAT.withName(\"" + f.name + "\")";
            case LONG -> "JAVA_LONG.withName(\"" + f.name + "\")";
            case DOUBLE -> "JAVA_DOUBLE.withName(\"" + f.name + "\")";
            case STRING, BYTES -> "MemoryLayout.structLayout("
                    + "JAVA_INT.withName(\"length\"), "
                    + "MemoryLayout.sequenceLayout(" + f.maxBytes + ", JAVA_BYTE).withName(\"bytes\"))"
                    + ".withName(\"" + f.name + "\")";
        };
    }

    private static long schemaHash(String name, int id, List<Field> fields) {
        StringBuilder canonical = new StringBuilder();
        canonical.append(name).append(':').append(id);
        for (Field f : fields) {
            canonical.append('|').append(f.name).append(':').append(f.kind)
                    .append(':').append(f.offset).append(':').append(f.size);
        }
        long hash = 0xcbf29ce484222325L;
        for (int i = 0; i < canonical.length(); i++) {
            hash ^= canonical.charAt(i);
            hash *= 0x100000001b3L;
        }
        return hash;
    }

    private static int align(int value, int alignment) {
        return (value + alignment - 1) & -alignment;
    }

    private static String capitalize(String s) {
        return Character.toUpperCase(s.charAt(0)) + s.substring(1);
    }

    private static String upper(String s) {
        StringBuilder b = new StringBuilder(s.length());
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (Character.isUpperCase(c) && i > 0) {
                b.append('_');
            }
            b.append(Character.toUpperCase(c));
        }
        return b.toString().toUpperCase(Locale.ROOT);
    }

    private static String escape(String s) {
        return s.replace("\\", "\\\\").replace("\"", "\\\"");
    }

    private void error(Element element, String message) {
        processingEnv.getMessager().printMessage(Diagnostic.Kind.ERROR, message, element);
        throw new AbortProcessingException();
    }

    private static final class AbortProcessingException extends RuntimeException {
        AbortProcessingException() {
            super(null, null, false, false);
        }
    }
}
