package org.swisspush.reststorage;
import java.util.List;



public class CollectionResource extends Resource {
    public List<Resource> items;

    /**
     * Restricts {@link #items} to the requested page.
     *
     * @param offset index of the first item to keep; a negative value keeps all items
     * @param count  maximum number of items to keep; a negative value keeps all items from {@code offset} on
     */
    public void paginate(int offset, int count) {
        if (offset < 0) {
            return;
        }
        int start = Math.min(offset, items.size());
        int end = count < 0 ? items.size() : start + Math.min(count, items.size() - start);
        items = items.subList(start, end);
    }
}
