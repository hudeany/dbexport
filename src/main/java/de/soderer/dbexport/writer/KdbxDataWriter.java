package de.soderer.dbexport.writer;

import java.io.IOException;
import java.io.OutputStream;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

import de.soderer.utilities.kdbx.KdbxDatabase;
import de.soderer.utilities.kdbx.KdbxWriter;
import de.soderer.utilities.kdbx.data.KdbxEntry;
import de.soderer.utilities.kdbx.data.KdbxGroup;

/**
 * Writer for KeePass database files (KDBX format). Each data item becomes an entry of the database.
 *
 * <p>
 * All entries are stored below a single root group, as expected by KeePass and KeePassXC. Optionally a result column
 * may contain the group path of each entry (e.g. "Internet/Mail"), relative to the root group. Missing groups are
 * created on the fly. The group path column itself is not stored as entry field.
 * </p>
 */
public class KdbxDataWriter implements DataWriter {
	/** Default name of the root group */
	public static final String DEFAULT_ROOT_GROUP_NAME = "Root";
	/** Default separator of group names within a group path */
	public static final String DEFAULT_GROUP_PATH_SEPARATOR = "/";

	private final char[] kdbxPassword;
	private KdbxWriter kdbxWriter = null;
	private KdbxDatabase kdbxDatabase = null;
	private List<String> columnNames = null;

	/** Name of the result column containing the group path of each entry, null for no grouping */
	private String groupPathColumnName = null;
	/** Separator of group names within a group path */
	private String groupPathSeparator = DEFAULT_GROUP_PATH_SEPARATOR;
	/** Name of the single top level group of the database */
	private String rootGroupName = DEFAULT_ROOT_GROUP_NAME;

	/** Single top level group of the database */
	private KdbxGroup rootGroup = null;
	/** Already created groups by their normalized path, to avoid searching the group tree for every item */
	private final Map<String, KdbxGroup> groupCache = new HashMap<>();

	/**
	 * Creates the writer.
	 *
	 * @param kdbxPassword the password of the KeePass database
	 */
	public KdbxDataWriter(final char[] kdbxPassword) {
		this.kdbxPassword = kdbxPassword;
	}

	/**
	 * Sets the name of the result column containing the group path of each entry.
	 *
	 * @param groupPathColumnName name of the column (case insensitive), or null or blank for no grouping
	 */
	public void setGroupPathColumnName(final String groupPathColumnName) {
		this.groupPathColumnName = groupPathColumnName == null || groupPathColumnName.isBlank() ? null : groupPathColumnName.trim();
	}

	/**
	 * Sets the separator of group names within a group path.
	 *
	 * @param groupPathSeparator the separator, default "/"
	 */
	public void setGroupPathSeparator(final String groupPathSeparator) {
		if (groupPathSeparator == null || groupPathSeparator.isEmpty()) {
			throw new IllegalArgumentException("Group path separator must not be empty");
		} else {
			this.groupPathSeparator = groupPathSeparator;
		}
	}

	/**
	 * Sets the name of the single top level group of the database.
	 *
	 * @param rootGroupName the name, default "Root"
	 */
	public void setRootGroupName(final String rootGroupName) {
		if (rootGroupName == null || rootGroupName.isBlank()) {
			throw new IllegalArgumentException("Root group name must not be empty");
		} else {
			this.rootGroupName = rootGroupName.trim();
		}
	}

	@Override
	public String getFileExtension() {
		return "kdbx";
	}

	@Override
	public boolean isBinaryFormat() {
		return true;
	}

	@Override
	public String getConfigurationLogString() {
		String configurationLogString = "KdbxRootGroupName: " + rootGroupName + "\n"
				+ "KdbxGroupPathColumn: " + (groupPathColumnName == null ? "none" : groupPathColumnName) + "\n";
		if (groupPathColumnName != null) {
			configurationLogString += "KdbxGroupPathSeparator: " + groupPathSeparator + "\n";
		}
		return configurationLogString;
	}

	@Override
	public void open(final OutputStream outputStream, final String sqlStatement, final List<DataColumn> columns) throws Exception {
		columnNames = DataColumn.getNames(columns);
		if (groupPathColumnName != null && columnNames.stream().noneMatch(groupPathColumnName::equalsIgnoreCase)) {
			throw new Exception("Configured KDBX group path column '" + groupPathColumnName + "' is not part of the result columns: " + String.join(", ", columnNames));
		}

		kdbxWriter = new KdbxWriter(outputStream);
		kdbxDatabase = new KdbxDatabase();
		rootGroup = new KdbxGroup().withName(rootGroupName).withExpanded(true);
		kdbxDatabase.getGroups().add(rootGroup);
		groupCache.clear();
	}

	@Override
	public void writeItem(final List<Object> values) throws Exception {
		final KdbxEntry kdbxEntry = new KdbxEntry();
		String groupPath = null;
		for (int i = 0; i < values.size(); i++) {
			final String columnName = columnNames.get(i);
			final Object value = values.get(i);
			if (groupPathColumnName != null && groupPathColumnName.equalsIgnoreCase(columnName)) {
				// The group path is structural information and is not stored as entry field
				groupPath = value == null ? null : value.toString();
			} else {
				kdbxEntry.getItems().put(columnName, value);
			}
		}
		getOrCreateGroup(groupPath).getEntries().add(kdbxEntry);
	}

	/**
	 * Returns the group for the given path relative to the root group, creating all missing groups on the way.
	 * Leading, trailing and doubled separators as well as whitespace around group names are ignored.
	 *
	 * @param groupPath the group path, null or blank for the root group
	 * @return the group to store the entry in
	 */
	private KdbxGroup getOrCreateGroup(final String groupPath) {
		if (groupPath == null || groupPath.isBlank()) {
			return rootGroup;
		}

		KdbxGroup parentGroup = rootGroup;
		final StringBuilder normalizedPath = new StringBuilder();
		for (final String rawGroupName : groupPath.split(Pattern.quote(groupPathSeparator))) {
			final String groupName = rawGroupName.trim();
			if (groupName.isEmpty()) {
				continue;
			}

			// Use a separator, which can not be part of a group name, as cache key delimiter
			normalizedPath.append('\0').append(groupName);
			final String cacheKey = normalizedPath.toString();

			KdbxGroup group = groupCache.get(cacheKey);
			if (group == null) {
				group = new KdbxGroup().withName(groupName);
				parentGroup.getGroups().add(group);
				groupCache.put(cacheKey, group);
			}
			parentGroup = group;
		}
		return parentGroup;
	}

	@Override
	public void finish() throws Exception {
		kdbxWriter.writeKdbxDatabase(kdbxDatabase, kdbxPassword);
		kdbxDatabase = null;
		rootGroup = null;
		groupCache.clear();
	}

	@Override
	public void close() throws IOException {
		if (kdbxWriter != null) {
			try {
				kdbxWriter.close();
			} catch (final Exception e) {
				e.printStackTrace();
			}
			kdbxWriter = null;
		}
	}
}
