package fr.master.philosophes.monitor;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.GetMapping;

@Controller
class DashboardController {
    private final boolean demoEnabled;

    DashboardController(@Value("${demo.enabled:false}") boolean demoEnabled) {
        this.demoEnabled = demoEnabled;
    }

    @GetMapping({"/", "/index.html"})
    String dashboard(Model model) {
        model.addAttribute("demoEnabled", demoEnabled);
        return "index";
    }
}
