package de.soderer.dbexport.writer;

import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.text.NumberFormat;
import java.time.format.DateTimeFormatter;
import java.util.Base64;
import java.util.Locale;

import de.soderer.utilities.NumberUtilities;
import de.soderer.utilities.StringUtilities;

/**
 * Base class of the writers of text formats: character encoding, date and number formats.
 */
public abstract class AbstractTextDataWriter implements DataWriter {
	/**
	 * Character encoding of the output.
	 */
	protected Charset encoding = StandardCharsets.UTF_8;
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
	/**
	 * Number format of the locale (without grouping).
	 */
	protected NumberFormat decimalFormat;
	/**
	 * Decimal separator, which overrides the one of the locale, or null.
	 */
	protected Character decimalSeparator;

	private DateTimeFormatter dateFormatterCache = null;
	private DateTimeFormatter dateTimeFormatterCache = null;

	/**
	 * Creates the writer with the default locale.
	 */
	protected AbstractTextDataWriter() {
		decimalFormat = NumberFormat.getNumberInstance(dateFormatLocale);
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

	/**
	 * Formats a number with the decimal separator, or else with the number format of the locale.
	 *
	 * @param number the number
	 * @return the formatted number
	 */
	protected String formatNumber(final Number number) {
		if (decimalSeparator != null) {
			return NumberUtilities.formatNumber(number, decimalSeparator, null);
		} else {
			return decimalFormat.format(number);
		}
	}

	/**
	 * Encodes binary data as Base64 text.
	 *
	 * @param data the binary data
	 * @return the Base64 text
	 */
	protected static String encodeBinary(final byte[] data) {
		return Base64.getEncoder().encodeToString(data);
	}

	/**
	 * Returns the configuration of the encoding and the locale for the export log.
	 *
	 * @return lines of "Key: value", each ending with a line break
	 */
	protected String getTextConfigurationLogString() {
		return "Encoding: " + encoding + "\n"
				+ "OutputFormatLocale: " + dateFormatLocale.getLanguage() + "\n"
				+ (StringUtilities.isNotBlank(dateFormatPattern) ? "DateFormatPattern: " + dateFormatPattern + "\n" : "")
				+ (StringUtilities.isNotBlank(dateTimeFormatPattern) ? "DateTimeFormatPattern: " + dateTimeFormatPattern + "\n" : "");
	}
}
