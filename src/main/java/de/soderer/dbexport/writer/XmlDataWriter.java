package de.soderer.dbexport.writer;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.text.NumberFormat;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Base64;
import java.util.Date;
import java.util.List;
import java.util.Locale;

import javax.xml.stream.XMLOutputFactory;
import javax.xml.stream.XMLStreamWriter;

import de.soderer.utilities.DateUtilities;
import de.soderer.utilities.NumberUtilities;
import de.soderer.utilities.StringUtilities;
import de.soderer.utilities.Utilities;
import de.soderer.utilities.xml.IndentedXMLStreamWriter;

/**
 * Writer for XML data (a "table" element with a "line" element per data item).
 */
public class XmlDataWriter implements DataWriter {
	/**
	 * Character encoding of the output.
	 */
	protected Charset encoding = StandardCharsets.UTF_8;

	private XMLStreamWriter xmlWriter = null;
	private OutputStream outputStream = null;
	private List<String> columnNames = null;

	private String indentation = "\t";
	private String nullValueText = "";
	private boolean beautify = false;

	/**
	 * Number format of the locale (without grouping).
	 */
	protected NumberFormat decimalFormat;
	/**
	 * Decimal separator, which overrides the one of the locale, or null.
	 */
	protected Character decimalSeparator;

	/**
	 * Locale of the date and number formats.
	 */
	protected Locale dateFormatLocale = Locale.getDefault();
	/**
	 * Date format pattern, which overrides the format of the locale, or null.
	 */
	protected String dateFormatPattern;
	/**
	 * Date time format pattern, which overrides the format of the locale, or null.
	 */
	protected String dateTimeFormatPattern;

	private DateTimeFormatter dateFormatterCache = null;
	private DateTimeFormatter dateTimeFormatterCache = null;

	/**
	 * Creates the writer with the default settings.
	 */
	public XmlDataWriter() {
		decimalFormat = NumberFormat.getNumberInstance(Locale.getDefault());
		decimalFormat.setGroupingUsed(false);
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
	 * Sets the decimal separator, which overrides the one of the locale.
	 *
	 * @param decimalSeparator the decimal separator (null is ignored)
	 */
	public void setDecimalSeparator(final Character decimalSeparator) {
		if (decimalSeparator != null) {
			this.decimalSeparator = decimalSeparator;
		}
	}

	/**
	 * Sets the locale of the date and number formats.
	 *
	 * @param dateFormatLocale the locale, or null for the system's default locale
	 */
	public void setDateFormatLocale(final Locale dateFormatLocale) {
		this.dateFormatLocale = dateFormatLocale == null ? Locale.getDefault() : dateFormatLocale;
		dateFormatterCache = null;
		dateTimeFormatterCache = null;
		decimalFormat = NumberFormat.getNumberInstance(this.dateFormatLocale);
		decimalFormat.setGroupingUsed(false);
	}

	/**
	 * Sets the date format pattern (Java format characters), which overrides the format of the locale.
	 *
	 * @param dateFormat the date format pattern (null is ignored)
	 */
	public void setDateFormat(final String dateFormat) {
		if (dateFormat != null) {
			dateFormatPattern = dateFormat;
			dateFormatterCache = null;
		}
	}

	/**
	 * Sets the date time format pattern (Java format characters), which overrides the format of the locale.
	 *
	 * @param dateTimeFormat the date time format pattern (null is ignored)
	 */
	public void setDateTimeFormat(final String dateTimeFormat) {
		if (dateTimeFormat != null) {
			dateTimeFormatPattern = dateTimeFormat;
			dateTimeFormatterCache = null;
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

	/**
	 * Returns the configuration of the encoding and the locale for the export log.
	 *
	 * @return lines of "Key: value", each ending with a line break
	 */
	private String getTextConfigurationLogString() {
		return "Encoding: " + encoding + "\n"
				+ "OutputFormatLocale: " + dateFormatLocale.getLanguage() + "\n"
				+ (StringUtilities.isNotBlank(dateFormatPattern) ? "DateFormatPattern: " + dateFormatPattern + "\n" : "")
				+ (StringUtilities.isNotBlank(dateTimeFormatPattern) ? "DateTimeFormatPattern: " + dateTimeFormatPattern + "\n" : "");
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
				xmlWriter.writeCharacters(Base64.getEncoder().encodeToString((byte[]) value));
			} else {
				xmlWriter.writeCharacters(value.toString());
			}
			xmlWriter.writeEndElement();
		}
		xmlWriter.writeEndElement();
	}

	/**
	 * Formats a number with the decimal separator, or else with the number format of the locale.
	 *
	 * @param number the number
	 * @return the formatted number
	 */
	private String formatNumber(final Number number) {
		if (decimalSeparator != null) {
			return NumberUtilities.formatNumber(number, decimalSeparator, null);
		} else {
			return decimalFormat.format(number);
		}
	}

	/**
	 * Returns the formatter for date values (default pattern "yyyy-MM-dd").
	 *
	 * @return the date formatter
	 */
	protected DateTimeFormatter getDateFormatter() {
		if (dateFormatterCache == null) {
			DateTimeFormatter formatter;
			if (StringUtilities.isNotBlank(dateFormatPattern)) {
				formatter = DateTimeFormatter.ofPattern(dateFormatPattern);
			} else {
				formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd");
			}
			if (dateFormatLocale != null) {
				formatter = formatter.localizedBy(dateFormatLocale);
			}
			dateFormatterCache = formatter;
		}
		return dateFormatterCache;
	}

	/**
	 * Returns the formatter for date time values (default pattern "yyyy-MM-dd'T'HH:mm:ss").
	 *
	 * @return the date time formatter
	 */
	protected DateTimeFormatter getDateTimeFormatter() {
		if (dateTimeFormatterCache == null) {
			DateTimeFormatter formatter;
			if (StringUtilities.isNotBlank(dateTimeFormatPattern)) {
				formatter = DateTimeFormatter.ofPattern(dateTimeFormatPattern);
			} else {
				formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss");
			}
			if (dateFormatLocale != null) {
				formatter = formatter.localizedBy(dateFormatLocale);
			}
			dateTimeFormatterCache = formatter;
		}
		return dateTimeFormatterCache;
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
