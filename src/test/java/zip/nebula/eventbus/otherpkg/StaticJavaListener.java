package zip.nebula.eventbus.otherpkg;

import java.util.ArrayList;
import java.util.List;
import zip.nebula.eventbus.InheritanceAndVisibilityTest.PingEvent;
import zip.nebula.eventbus.Subscribe;

public class StaticJavaListener {
    public static final List<String> calls = new ArrayList<>();

    @Subscribe
    private static void onStatic(PingEvent event) {
        calls.add("static:" + event.getTag());
    }
}
