package de.soderer.dbexport.writer;

import java.io.IOException;
import java.io.OutputStream;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZonedDateTime;
import java.util.Date;
import java.util.List;

import javax.xml.stream.XMLOutputFactory;
import javax.xml.stream.XMLStreamWriter;

import de.soderer.utilities.DateUtilities;
import de.soderer.utilities.Utilities;
import de.soderer.utilities.xml.IndentedXMLStreamWriter;

/**
 * Writer for XML data (a "table" element with a "line" element per data item).
 */
public class XmlDataWriter extends AbstractTextDataWriter {
	private XMLStreamWriter xmlWriter = null;
	private OutputStream outputStream = null;
	private List<String> columnNames = null;

	private String indentation = "\t";
	private String nullValueText = "";
	private boolean beautify = false;

	/**
	 * Creates the writer with the default settings.
	 */
	public XmlDataWriter() {
		// Nothing to initialize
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
	 * Sets the text for null values. Default is an empty text.
	 *
	 * @param nullValueText the text for null values
	 */
	public void setNullValueText(final String nullValueText) {
		this.nullValueText = nullValueText;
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
		return "xml";
	}

	@Override
	public String getConfigurationLogString() {
		return getTextConfigurationLogString()
				+ "Beautify: " + beautify + "\n"
				+ "Indentation: \"" + indentation + "\"\n";
	}

	@Override
	public void open(final OutputStream output, final String sqlStatement, final List<DataColumn> columns) throws Exception {
		outputStream = output;
		if (beautify) {
			xmlWriter = new IndentedXMLStreamWriter(output, encoding, indentation);
		} else {
			xmlWriter = XMLOutputFactory.newInstance().createXMLStreamWriter(output, encoding.name());
		}
		columnNames = DataColumn.getNames(columns);

		// Root node
		xmlWriter.writeStartDocument(encoding.name(), "1.0");
		xmlWriter.writeStartElement("table");
		xmlWriter.writeAttribute("statement", sqlStatement);
	}

	@Override
	public void writeItem(final List<Object> values) throws Exception {
		xmlWriter.writeStartElement("line");
		for (int i = 0; i < values.size(); i++) {
			final Object value = values.get(i);
			xmlWriter.writeStartElement(columnNames.get(i));
			if (value == null) {
				xmlWriter.writeCharacters(nullValueText);
			} else if (value instanceof LocalDate) {
				xmlWriter.writeCharacters(getDateFormatter().format((LocalDate) value));
			} else if (value instanceof LocalDateTime) {
				xmlWriter.writeCharacters(getDateTimeFormatter().format((LocalDateTime) value));
			} else if (value instanceof ZonedDateTime) {
				xmlWriter.writeCharacters(getDateTimeFormatter().format((ZonedDateTime) value));
			} else if (value instanceof Date) {
				xmlWriter.writeCharacters(getDateFormatter().format(DateUtilities.getLocalDateTimeForDate((Date) value)));
			} else if (value instanceof Number) {
				xmlWriter.writeCharacters(formatNumber((Number) value));
			} else if (value instanceof String) {
				xmlWriter.writeCharacters((String) value);
			} else if (value instanceof byte[]) {
				xmlWriter.writeCharacters(encodeBinary((byte[]) value));
			} else {
				xmlWriter.writeCharacters(value.toString());
			}
			xmlWriter.writeEndElement();
		}
		xmlWriter.writeEndElement();
	}

	@Override
	public void finish() throws Exception {
		// Close root node and document
		xmlWriter.writeEndElement();
		xmlWriter.writeEndDocument();
	}

	@Override
	public void close() throws IOException {
		if (xmlWriter != null) {
			try {
				xmlWriter.close();
			} catch (final Exception e) {
				e.printStackTrace();
			}
			xmlWriter = null;
		}
		// XMLStreamWriter.close() does not close the underlying stream
		Utilities.closeQuietly(outputStream);
		outputStream = null;
	}
}
