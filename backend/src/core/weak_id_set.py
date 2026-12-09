"""
Utility module for managing weak references to objects using their id().
Like WeakSet, but elements are stored using their id() independently of their hash.
"""

import weakref


class WeakIdSet:

    def __init__(self, iterable=()):
        self._data = {}
        for item in iterable:
            self.add(item)

    def __contains__(self, item):
        ref = self._data.get(id(item))
        return ref is not None and ref() is item

    def __iter__(self):
        # Snapshot prevents problems during changes while
        # iterating through Weakref callbacks.
        for key, ref in list(self._data.items()):
            obj = ref()
            if obj is not None:
                yield obj
            elif self._data.get(key) is ref:
                # Remove dead reference
                del self._data[key]

    def __len__(self):
        #  Remove any remaining dead references
        dead = [key for key, ref in self._data.items() if ref() is None]
        for key in dead:
            del self._data[key]
        return len(self._data)

    def add(self, item):
        key = id(item)

        # Already contains exactly this object?
        if self.__contains__(item):
            return

        self_ref = weakref.ref(self)

        def cleanup(ref):
            # Cleanup callback for when the weakly-referenced
            # object is garbage collected.
            owner = self_ref()
            if owner is not None:
                # Protection against reused IDs
                if owner._data.get(key) is ref:
                    del owner._data[key]

        self._data[key] = weakref.ref(item, cleanup)

    def discard(self, item):
        key = id(item)
        ref = self._data.get(key)

        if ref is not None and ref() is item:
            del self._data[key]

    def remove(self, item):
        if item not in self:
            raise KeyError(item)
        self.discard(item)

    def clear(self):
        self._data.clear()
