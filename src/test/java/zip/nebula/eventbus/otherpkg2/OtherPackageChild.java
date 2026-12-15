package zip.nebula.eventbus.otherpkg2;

import zip.nebula.eventbus.InheritanceAndVisibilityTest.PingEvent;
import zip.nebula.eventbus.Subscribe;
import zip.nebula.eventbus.otherpkg.OtherPackageParent;

public class OtherPackageChild extends OtherPackageParent {
    @Subscribe(priority = 10)
    void onPackagePrivate(PingEvent event) {
        log.add("otherPkgChild:" + event.getTag());
    }
}
