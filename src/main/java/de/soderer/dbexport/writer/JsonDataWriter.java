package de.soderer.dbexport.writer;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZonedDateTime;
import java.util.Base64;
import java.util.Date;
import java.util.List;

import de.soderer.json.JsonWriter;

/**
 * Writer for JSON data (an array of objects).
 */
public class JsonDataWriter implements DataWriter {
	/**
	 * Character encoding of the output.
	 */
	protected Charset encoding = StandardCharsets.UTF_8;

	private JsonWriter jsonWriter = null;
	private List<String> columnNames = null;

	private String indentation = "\t";
	private boolean beautify = false;

	/**
	 * Creates the writer with ISO 8601 date formats.
	 */
	public JsonDataWriter() {
	}

	/**
	 * Sets the character encoding of the output. Default is UTF-8.
	 *
	 * @param encoding the character encoding (null is ignored)
	 */
	public void setEncoding(final Charset encoding) {
		if (encoding != null) {
			this.encoding = encoding;
		}
	}

	/**
	 * Sets the indentation of beautified output. Default is a tab.
	 *
	 * @param indentation the indentation string
	 */
	public void setIndentation(final String indentation) {
		this.indentation = indentation;
	}

	/**
	 * Sets whether the output is indented (default: false).
	 *
	 * @param beautify true if the output is indented
	 */
	public void setBeautify(final boolean beautify) {
		this.beautify = beautify;
	}

	@Override
	public String getFileExtension() {
		return "json";
	}

	@Override
	public String getConfigurationLogString() {
		return getTextConfigurationLogString()
				+ "Beautify: " + beautify + "\n"
				+ "Indentation: \"" + indentation + "\"\n";
	}

	/**
	 * Returns the configuration of the encoding and the locale for the export log.
	 *
	 * @return lines of "Key: value", each ending with a line break
	 */
	private String getTextConfigurationLogString() {
		return "Encoding: " + encoding + "\n";
	}

	@Override
	public void open(final OutputStream outputStream, final String sqlStatement, final List<DataColumn> columns) throws Exception {
		jsonWriter = new JsonWriter(outputStream, encoding);
		jsonWriter.setIndentation(indentation);
		jsonWriter.setUglify(!beautify);
		columnNames = DataColumn.getNames(columns);
		jsonWriter.openJsonArray();
	}

	@Override
	public void writeItem(final List<Object> values) throws Exception {
		jsonWriter.openJsonObject();
		for (int i = 0; i < values.size(); i++) {
			final Object value = values.get(i);
			jsonWriter.openJsonObjectProperty(columnNames.get(i));
			if (value == null) {
				jsonWriter.addSimpleJsonObjectPropertyValueNull();
			} else if (value instanceof Boolean) {
				jsonWriter.addSimpleJsonObjectPropertyValue((Boolean) value);
			} else if (value instanceof Date) {
				jsonWriter.addSimpleJsonObjectPropertyValue((Date) value);
			} else if (value instanceof LocalDate) {
				jsonWriter.addSimpleJsonObjectPropertyValue((LocalDate) value);
			} else if (value instanceof LocalDateTime) {
				jsonWriter.addSimpleJsonObjectPropertyValue((LocalDateTime) value);
			} else if (value instanceof Number) {
				jsonWriter.addSimpleJsonObjectPropertyValue((Number) value);
			} else if (value instanceof String) {
				jsonWriter.addSimpleJsonObjectPropertyValue((String) value);
			} else if (value instanceof ZonedDateTime) {
				jsonWriter.addSimpleJsonObjectPropertyValue((ZonedDateTime) value);
			} else if (value instanceof byte[]) {
				jsonWriter.addSimpleJsonObjectPropertyValue(Base64.getEncoder().encodeToString((byte[]) value));
			} else {
				throw new Exception("Unexpected data type: " + value.getClass().getSimpleName());
			}
		}
		jsonWriter.closeJsonObject();
	}

	@Override
	public void finish() throws Exception {
		jsonWriter.closeJsonArray();
	}

	@Override
	public void close() throws IOException {
		if (jsonWriter != null) {
			try {
				jsonWriter.close();
			} catch (final Exception e) {
				e.printStackTrace();
			}
			jsonWriter = null;
		}
	}
}
