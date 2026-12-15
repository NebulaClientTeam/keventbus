package zip.nebula.eventbus.otherpkg;

import zip.nebula.eventbus.InheritanceAndVisibilityTest.PingEvent;
import zip.nebula.eventbus.Subscribe;

public class SamePackageChild extends OtherPackageParent {
    @Subscribe(priority = 10)
    @Override
    void onPackagePrivate(PingEvent event) {
        log.add("samePkgChild:" + event.getTag());
    }
}
