package zip.nebula.eventbus.otherpkg;

import java.util.ArrayList;
import java.util.List;
import zip.nebula.eventbus.InheritanceAndVisibilityTest.PingEvent;
import zip.nebula.eventbus.Subscribe;

public class OtherPackageParent {
    public final List<String> log = new ArrayList<>();

    @Subscribe(priority = 5)
    void onPackagePrivate(PingEvent event) {
        log.add("parentPkgPrivate:" + event.getTag());
    }
}
