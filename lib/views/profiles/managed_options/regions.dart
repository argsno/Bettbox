part of '../managed_options.dart';

class _CustomRegionDialog extends StatefulWidget {
  final CustomRegion? region;
  final Set<String> existingNames;

  const _CustomRegionDialog({this.region, required this.existingNames});

  @override
  State<_CustomRegionDialog> createState() => _CustomRegionDialogState();
}

class _CustomRegionDialogState extends State<_CustomRegionDialog> {
  late final TextEditingController _nameController = TextEditingController(
    text: widget.region?.name ?? '',
  );
  late final TextEditingController _regexController = TextEditingController(
    text: widget.region?.regex ?? '',
  );
  final GlobalKey<FormState> _formKey = GlobalKey<FormState>();

  @override
  void dispose() {
    _nameController.dispose();
    _regexController.dispose();
    super.dispose();
  }

  void _submit() {
    if (!_formKey.currentState!.validate()) return;
    final name = _nameController.text.trim();
    final regex = _regexController.text.trim();
    Navigator.of(context).pop(CustomRegion(name: name, regex: regex));
  }

  @override
  Widget build(BuildContext context) {
    return CommonDialog(
      title: widget.region == null
          ? appLocalizations.addRegion
          : appLocalizations.edit,
      actions: [
        TextButton(
          onPressed: () => Navigator.of(context).pop(),
          child: Text(appLocalizations.cancel),
        ),
        TextButton(onPressed: _submit, child: Text(appLocalizations.confirm)),
      ],
      child: Form(
        key: _formKey,
        autovalidateMode: AutovalidateMode.onUserInteraction,
        child: Wrap(
          runSpacing: 16,
          children: [
            TvTextField(
              builder: (tv) => TextFormField(
                focusNode: tv.focusNode,
                readOnly: tv.readOnly,
                showCursor: tv.showCursor,
                controller: _nameController,
                decoration: InputDecoration(
                  border: const OutlineInputBorder(),
                  labelText: appLocalizations.regionName,
                ),
                validator: (value) {
                  final trimmed = value?.trim() ?? '';
                  if (trimmed.isEmpty) {
                    return appLocalizations.emptyTip(
                      appLocalizations.regionName,
                    );
                  }
                  if (trimmed.contains(',') || trimmed.contains('\n')) {
                    return appLocalizations.routeNameInvalid;
                  }
                  if (widget.region?.name != trimmed &&
                      widget.existingNames.contains(trimmed)) {
                    return appLocalizations.existsTip(
                      appLocalizations.regionName,
                    );
                  }
                  return null;
                },
              ),
            ),
            TvTextField(
              builder: (tv) => TextFormField(
                focusNode: tv.focusNode,
                readOnly: tv.readOnly,
                showCursor: tv.showCursor,
                controller: _regexController,
                decoration: InputDecoration(
                  border: const OutlineInputBorder(),
                  labelText: appLocalizations.regionRegex,
                ),
                validator: (value) {
                  final trimmed = value?.trim() ?? '';
                  if (trimmed.isEmpty) {
                    return appLocalizations.emptyTip(
                      appLocalizations.regionRegex,
                    );
                  }
                  try {
                    RegExp(trimmed);
                  } catch (_) {
                    return appLocalizations.regexInvalid;
                  }
                  return null;
                },
              ),
            ),
          ],
        ),
      ),
    );
  }
}

class _RegionsSheet extends StatefulWidget {
  final SheetType type;
  final List<RouteRegion> regions;
  final List<CustomRegion> customRegions;
  final Map<String, String?> icons;
  final List<String> enabled;
  // Null when the script does not declare the option: the row stays hidden
  // so an older script never shows a dead switch.
  final bool? otherGroupOption;
  final void Function(
    List<String> enabled,
    List<CustomRegion> customRegions,
    bool? otherGroupOption,
  )
  onSave;

  const _RegionsSheet({
    required this.type,
    required this.regions,
    this.customRegions = const [],
    required this.icons,
    required this.enabled,
    this.otherGroupOption,
    required this.onSave,
  });

  @override
  State<_RegionsSheet> createState() => _RegionsSheetState();
}

class _RegionsSheetState extends State<_RegionsSheet> {
  late final Set<String> _enabled = widget.enabled.toSet();
  late final List<CustomRegion> _customRegions = List.of(widget.customRegions);
  late bool? _otherGroupOption = widget.otherGroupOption;
  bool _dirty = false;

  Future<void> _handleSave() async {
    final allNames = [
      for (final region in widget.regions) region.name,
      for (final region in _customRegions) region.name,
    ];
    widget.onSave(
      [
        for (final name in allNames)
          if (_enabled.contains(name)) name,
      ],
      _customRegions,
      _otherGroupOption,
    );
    _dirty = false;
    if (mounted) Navigator.of(context).pop();
  }

  Future<bool> _confirmDiscard() async {
    if (!_dirty) return true;
    return showSaveChangesDialog(onSave: _handleSave);
  }

  Future<void> _handleAddOrEditCustomRegion([
    CustomRegion? region,
    int? index,
  ]) async {
    final existingNames = {
      for (final r in widget.regions) r.name,
      for (final cr in _customRegions)
        if (cr != region) cr.name,
      // A custom region sharing a generated group's name would emit two
      // same-named proxy groups and break the whole config.
      _otherGroupOptionKey,
      _streamingGroupName,
    };
    final res = await globalState.showCommonDialog<CustomRegion>(
      child: _CustomRegionDialog(region: region, existingNames: existingNames),
    );
    if (res == null) return;
    setState(() {
      if (index != null && region != null) {
        _customRegions[index] = res;
        if (region.name != res.name) {
          if (_enabled.remove(region.name)) {
            _enabled.add(res.name);
          }
        }
      } else {
        _customRegions.add(res);
        _enabled.add(res.name);
      }
      _dirty = true;
    });
  }

  void _handleDeleteCustomRegion(int index) {
    setState(() {
      final removed = _customRegions.removeAt(index);
      _enabled.remove(removed.name);
      _dirty = true;
    });
  }

  String? _customIconUrl(String name) {
    final alias =
        defaultRouteAliases[name.trim().toLowerCase()] ??
        defaultRouteAliases[name.trim()];
    if (alias != null) {
      return routeIconUrl(alias);
    }
    return null;
  }

  Widget _optionRow({
    required String name,
    required String icon,
    required bool value,
    required ValueChanged<bool> onChanged,
  }) => Padding(
    padding: const EdgeInsets.symmetric(vertical: 4),
    child: CommonCard(
      type: CommonCardType.filled,
      child: ListTile(
        contentPadding: const EdgeInsets.symmetric(horizontal: 16),
        leading: _RouteIcon(url: routeIconUrl(icon)),
        title: Text(name),
        trailing: Switch(value: value, onChanged: onChanged),
      ),
    ),
  );

  @override
  Widget build(BuildContext context) {
    final regions = widget.regions;
    final otherOptionVisible = _otherGroupOption != null;
    // The other-node row closes the list, matching where the script emits the
    // group: after every region group.
    final optionRows = [
      if (otherOptionVisible)
        _optionRow(
          name: _otherGroupOptionKey,
          icon: 'WorldMap.svg',
          value: _otherGroupOption!,
          onChanged: (value) => setState(() {
            _otherGroupOption = value;
            _dirty = true;
          }),
        ),
    ];
    return CommonPopScope(
      onPop: _confirmDiscard,
      child: AdaptiveSheetScaffold(
        type: widget.type,
        title: appLocalizations.regionGroups,
        actions: [
          IconButton(
            onPressed: () => _handleAddOrEditCustomRegion(),
            icon: const AppIcon(Icons.add),
            tooltip: appLocalizations.add,
          ),
          if (_dirty)
            IconButton(
              onPressed: _handleSave,
              icon: const AppIcon(Icons.save),
              tooltip: appLocalizations.save,
            ),
        ],
        body: ListView.builder(
          padding: const EdgeInsets.symmetric(horizontal: 12, vertical: 8),
          itemCount: regions.length + _customRegions.length + optionRows.length,
          itemBuilder: (context, index) {
            if (index < regions.length) {
              final region = regions[index];
              return Padding(
                padding: const EdgeInsets.symmetric(vertical: 4),
                child: CommonCard(
                  type: CommonCardType.filled,
                  child: ListTile(
                    contentPadding: const EdgeInsets.symmetric(horizontal: 16),
                    leading: _RouteIcon(url: widget.icons[region.name]),
                    title: Text(region.name),
                    trailing: Switch(
                      value: _enabled.contains(region.name),
                      onChanged: (value) => setState(() {
                        if (value) {
                          _enabled.add(region.name);
                        } else {
                          _enabled.remove(region.name);
                        }
                        _dirty = true;
                      }),
                    ),
                  ),
                ),
              );
            }
            final customCount = _customRegions.length;
            if (index < regions.length + customCount) {
              final customIndex = index - regions.length;
              final customRegion = _customRegions[customIndex];
              return Padding(
                padding: const EdgeInsets.symmetric(vertical: 4),
                child: CommonCard(
                  type: CommonCardType.filled,
                  child: ListTile(
                    contentPadding: const EdgeInsets.symmetric(horizontal: 16),
                    leading: _RouteIcon(url: _customIconUrl(customRegion.name)),
                    title: Text(customRegion.name),
                    subtitle: Text(
                      customRegion.regex,
                      maxLines: 1,
                      overflow: TextOverflow.ellipsis,
                      style: context.textTheme.bodySmall?.toLight,
                    ),
                    trailing: Row(
                      mainAxisSize: MainAxisSize.min,
                      children: [
                        IconButton(
                          icon: const AppIcon(Icons.delete_outline),
                          onPressed: () =>
                              _handleDeleteCustomRegion(customIndex),
                        ),
                        Switch(
                          value: _enabled.contains(customRegion.name),
                          onChanged: (value) => setState(() {
                            if (value) {
                              _enabled.add(customRegion.name);
                            } else {
                              _enabled.remove(customRegion.name);
                            }
                            _dirty = true;
                          }),
                        ),
                      ],
                    ),
                    onTap: () =>
                        _handleAddOrEditCustomRegion(customRegion, customIndex),
                  ),
                ),
              );
            }
            return optionRows[index - regions.length - customCount];
          },
        ),
      ),
    );
  }
}
